"""The gateway as a real process, beside a real `ingest`: what one process cannot show.

Either starts first; `ingest` is killed while it writes, and stopped while the gateway
waits for it; a signal comes in the middle of a request; the threads the running gateway
has. Samples go in by remote write or as text, and are read back from the log.
"""

import json
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from tests.background import in_background
from tests.gateway_serving import TEXT, Reply, message
from tests.ingest_process import IngestProcess, series, status, write
from tests.port_client import socket_directory
from tests.proc import WAIT, sockets, threads, until
from tests.proc import status as proc_status
from tests.stores import disk_events
from tests.test_end_to_end import CHECK, killed, listening, start, terminate

pytestmark = pytest.mark.process

LABELS = {"__name__": "temp", "host": "a"}
START = int(time.time() * 1000) - 60_000  # inside the retention


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


class Pair:
    """The two processes, each started when a test wants it."""

    def __init__(self, directory: Path, path: Path) -> None:
        self.config, self.data = directory / "config", directory / "data"
        (self.config / "checks").mkdir(parents=True)
        (self.config / "checks" / "hot.json").write_text(json.dumps(CHECK))
        self.data.mkdir()
        self._path = str(path)
        self.started: list[IngestProcess | subprocess.Popen[str]] = []
        self.ingest: IngestProcess
        self.gateway: subprocess.Popen[str]
        self.url: str

    def start_ingest(self) -> None:
        command = [sys.executable, "-m", "gregoreo", "ingest", "--socket", self._path]
        self.ingest = IngestProcess(self.config, self.data, command=command)
        self.started.append(self.ingest)

    def start_gateway(self) -> None:
        self.gateway = start("gateway", "--socket", self._path, "--port", "0")
        self.started.append(self.gateway)
        self.url = listening(self.gateway)

    def connected(self) -> socket.socket:
        host, port = self.url.removeprefix("http://").split(":")
        return socket.create_connection((host, int(port)), timeout=WAIT)

    def stop(self) -> None:
        """Both end as they should, and neither has anything to say."""
        assert terminate(self.gateway) == (0, "")
        assert self.ingest.terminate() == 0, "".join(self.ingest.lines)

    def times(self) -> list[int]:
        """When the samples in the log are from, in the order they were written."""
        events = [recorded.event for recorded in disk_events(self.data)]
        return [e.sample.timestamp - START for e in events if isinstance(e, SampleAppended)]


@pytest.fixture
def pair(tmp_path: Path, path: Path) -> Iterator[Pair]:
    both = Pair(tmp_path, path)
    try:
        yield both
    finally:
        killed(*both.started)


@pytest.mark.parametrize("first", ["gateway", "ingest"])
def test_either_process_may_start_first(pair: Pair, first: str) -> None:
    sample = [series(LABELS, START, 0.5)]
    if first == "gateway":
        pair.start_gateway()
        assert write(pair.url, sample) == 503
        assert status(pair.url)[0] == 503
        pair.start_ingest()
    else:
        pair.start_ingest()
        pair.start_gateway()
    assert write(pair.url, sample) == 204
    assert status(pair.url) == (200, {"status": "ok", "problems": [], "owed": {"count": 0}})
    pair.stop()
    assert pair.times() == [0]


def test_an_ingest_killed_as_it_writes_loses_and_repeats_nothing(pair: Pair) -> None:
    requests, samples = 120, 200
    pair.start_ingest()
    pair.start_gateway()
    settled = 0
    refused = 0

    def sender() -> None:
        """Each request in turn, again and again until it is settled, as a Prometheus."""
        nonlocal settled, refused
        for number in range(requests):
            times = range(number * samples, (number + 1) * samples)
            request = [TimeSeries(tuple(LABELS.items()), tuple((START + t, 0.5) for t in times), 0)]
            deadline = time.monotonic() + WAIT
            while (said := write(pair.url, request)) != 204:
                assert said == 503
                assert time.monotonic() < deadline, "never settled"
                refused += 1
                time.sleep(0.01)
            settled += 1

    def past(number: int) -> Callable[[], bool]:
        return lambda: settled >= number or sending.done()

    sending = in_background(sender)
    for number in (20, 50, 80):
        until(past(number), f"request {number}")
        assert not sending.done(), sending.exception()
        pair.ingest.kill9()
        pair.start_ingest()
    sending.result(2 * WAIT)
    assert refused  # it was not there for a while
    pair.stop()
    assert pair.times() == list(range(requests * samples))


def test_a_stopped_ingest_is_a_503_in_bounded_time_and_found_again(pair: Pair) -> None:
    pair.start_ingest()
    pair.start_gateway()
    assert write(pair.url, [series(LABELS, START, 0.5)]) == 204
    pair.ingest.proc.send_signal(signal.SIGSTOP)
    until(lambda: proc_status(pair.ingest.proc.pid, "State") == "T", "ingest stopped")
    second = [series(LABELS, START + 1, 0.5)]
    # The gateway gives it 10 seconds. The client here waits for 30, and no answer in that
    # time is an error of its own.
    began = time.monotonic()
    assert write(pair.url, second, timeout=WAIT) == 503
    assert time.monotonic() - began > 9  # not given up at once either
    pair.ingest.proc.send_signal(signal.SIGCONT)
    assert write(pair.url, second, timeout=WAIT) == 204
    assert status(pair.url)[0] == 200
    pair.stop()
    assert pair.times() == [0, 1]


@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_in_the_middle_of_a_body_lets_the_request_finish(
    pair: Pair, number: signal.Signals
) -> None:
    pair.start_ingest()
    pair.start_gateway()
    pid = pair.gateway.pid
    sent = message(
        "POST", TEXT, f'temp{{host="a"}} 1 {START}\ntemp{{host="a"}} 1 {START + 1}\n'.encode()
    )
    idle = sockets(pid)
    with pair.connected() as client:
        client.sendall(sent[:-20])
        until(lambda: sockets(pid) > idle, "the request accepted")
        until(lambda: proc_status(pid, "State") == "S", "the gateway waiting for the rest")
        waits = int(proc_status(pid, "voluntary_ctxt_switches"))
        pair.gateway.send_signal(number)
        # It waits again: the signal's handler has run, and the request holds the stop.
        until(
            lambda: int(proc_status(pid, "voluntary_ctxt_switches")) > waits, "the signal handled"
        )
        assert threads(pid) == 1  # a stop starts no thread either
        client.sendall(sent[-20:])
        reply = Reply.read(b"".join(iter(lambda: client.recv(4096), b"")))
    assert reply.status == 204
    assert pair.gateway.wait(WAIT) == 0
    assert pair.ingest.terminate() == 0
    assert pair.times() == [0, 1]


def test_the_gateway_has_one_thread_at_every_moment(pair: Pair) -> None:
    pair.start_ingest()
    pair.start_gateway()
    pid = pair.gateway.pid
    assert threads(pid) == 1  # bound, nothing served yet

    def sender(number: int) -> set[int]:
        seen = set()
        for n in range(12):
            labels = LABELS | {"sender": str(number)}
            assert write(pair.url, [series(labels, START + n, n)], timeout=WAIT) == 204
            seen.add(threads(pid))
        return seen

    sending = [in_background(sender, number) for number in range(16)]
    assert set().union(*(future.result(2 * WAIT) for future in sending)) == {1}
    # n = 1 and more is over the check's threshold: owed, which is no problem before 60 s.
    code, body = status(pair.url)
    owed = body.pop("owed")
    assert (code, body) == (200, {"status": "ok", "problems": []})
    assert owed["count"] > 0
    assert 0 <= owed["waited_seconds"] < 60
    pair.stop()
