"""The port of a real `ingest`: a client on its socket, from another process.

What only a process can show: that a sample sent by it becomes a notification in
`deliver`'s journal, that a killed `ingest` loses nothing it acknowledged and starts
again on the socket it left, and the exit codes. Every wait is bounded.
"""

import json
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.ingest.application.config import load_config
from tests.ingest_process import ROOT, IngestProcess
from tests.port_client import PortClient, Reporter, StreamOver, labelled, socket_directory
from tests.stores import disk_events
from tests.test_end_to_end import (
    CHECK,
    DEADLINE,
    SERIES,
    expected,
    killed,
    start_deliver,
    terminate,
    transition,
    wait_for_lines,
)
from tests.test_one_thread import BROKEN

pytestmark = pytest.mark.process


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture
def config(tmp_path: Path) -> Path:
    directory = tmp_path / "config"
    (directory / "checks").mkdir(parents=True)
    (directory / "checks" / "hot.json").write_text(json.dumps(CHECK))
    return directory


def _data(tmp_path: Path, name: str = "data") -> Path:
    directory = tmp_path / name
    directory.mkdir(exist_ok=True)
    return directory


def _command(path: Path) -> list[str]:
    return [sys.executable, "-m", "gregoreo", "ingest", "--socket", str(path)]


def _ingest(config: Path, data: Path, path: Path) -> IngestProcess:
    return IngestProcess(config, data, command=_command(path))


def _now() -> int:
    """A minute ago, ms: a sample older than the retention is refused, and a refused
    one is acknowledged with nothing written."""
    return int(time.time() * 1000) - 60_000


def _values(data: Path) -> list[float]:
    """The samples in the log, in its order."""
    return [e.event.sample.value for e in disk_events(data) if isinstance(e.event, SampleAppended)]


def test_a_sample_sent_to_the_port_is_journaled_by_deliver(
    tmp_path: Path, config: Path, path: Path
) -> None:
    [check] = load_config(config).checks
    data, journal = _data(tmp_path), tmp_path / "journal.jsonl"
    ingest = _ingest(config, data, path)
    deliver = start_deliver(data, journal)
    try:
        t = _now()
        with PortClient.connected(path) as client:
            reporter = Reporter(client)
            assert reporter.report(t, [(SERIES, 0.95)]) == []  # by its labels
            assert reporter.report(t + 15_000, [(SERIES, 0.5)]) == []  # by its id
            fired, resolved = map(transition, wait_for_lines(journal, 2, deliver))
            assert fired.pop("lsn") < resolved.pop("lsn")
            assert fired == expected(check.version, ("ok", "firing"), t, 0.95)
            assert resolved == expected(check.version, ("firing", "ok"), t + 15_000, 0.5)
            assert terminate(deliver)[0] == 0
            # A stop ends the stream without a word, and the client that is still there.
            assert ingest.terminate() == 0
            assert client.read() is None
    finally:
        killed(deliver, ingest)


def test_a_killed_ingest_starts_again_on_its_socket_and_a_resend_repeats_nothing(
    tmp_path: Path, config: Path, path: Path
) -> None:
    data = _data(tmp_path)
    t = _now()
    frames = [labelled(t + n, "a", value=float(n)) for n in range(200)]
    first = _ingest(config, data, path)
    second = None
    try:
        with PortClient.connected(path) as client:
            for frame in frames[:100]:
                client.send(frame)
            for _ in range(20):
                client.acknowledged()
            first.kill9()  # with frames in flight, some written and not acknowledged
            told = client.settled + len(client.rest())
        assert path.is_socket()
        second = _ingest(config, data, path)
        with PortClient.connected(path) as client:
            for frame in frames[20:]:
                assert client.report(frame).refused == ()
        assert second.terminate() == 0
    finally:
        killed(first, *([] if second is None else [second]))
    assert told >= 20
    assert _values(data) == [float(n) for n in range(200)]


def test_a_flood_of_connections_leaves_the_log_its_descriptors(
    tmp_path: Path, config: Path, path: Path
) -> None:
    # Clients that only connect, more of them than `ingest` may open files, while another
    # reports: the log goes on to its next segments, each a file more to open.
    (config / "shard.json").write_text(json.dumps({"segment_size": 1024}))
    data, t = _data(tmp_path), _now()
    limited = ["sh", "-c", 'ulimit -n 128 && exec "$@"', "sh", *_command(path)]
    ingest = IngestProcess(config, data, command=limited)
    flood: list[socket.socket] = []
    try:
        with PortClient.connected(path) as client:
            assert client.report(labelled(t, "a")).refused == ()
            for _ in range(200):
                flood.append(socket.socket(socket.AF_UNIX))
                flood[-1].settimeout(DEADLINE)
                flood[-1].connect(str(path))
            for n in range(1, 200):
                assert client.report(labelled(t + n, "a", value=float(n))).refused == ()
        for one in flood:
            one.close()
        with PortClient.connected(path) as late:
            assert late.report(labelled(t + 200, "a", value=200.0)).refused == ()
        assert ingest.terminate() == 0
    finally:
        for one in flood:
            one.close()
        killed(ingest)
    assert _values(data)[-200:] == [float(n) for n in range(1, 201)]
    assert max(int(p.stem) for p in (data / "wal").glob("*.seg")) > 0, "the log never rolled"


@pytest.mark.parametrize("other", ["data", "other"])
def test_a_second_ingest_exits_2_and_the_first_keeps_its_socket(
    tmp_path: Path, config: Path, path: Path, other: str
) -> None:
    first = _ingest(config, _data(tmp_path), path)
    try:
        with PortClient.connected(path) as client:
            second = subprocess.run(
                [
                    *(*_command(path), "--config", str(config)),
                    *("--data", str(_data(tmp_path, other)), "--port", "0"),
                ],
                cwd=ROOT,
                capture_output=True,
                text=True,
                timeout=DEADLINE,
                check=False,
            )
            assert (second.returncode, second.stderr.count("\n")) == (2, 1), second.stderr
            assert "in use" in second.stderr
            assert client.report(labelled(_now(), "a")).refused == ()
        with PortClient.connected(path) as late:
            assert late.report(labelled(_now(), "b")).refused == ()
        assert first.terminate() == 0
    finally:
        killed(first)


BROKEN_INGEST = """
import argparse, signal, sys
from pathlib import Path
from gregoreo.__main__ import disk_compactor, ready
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.port import port_server
from gregoreo.ingest.adapters.remote_write.http_ingest import serve
from gregoreo.ingest.application.config import load_config
from gregoreo.ingest.application.delivery import Refusing
from tests.test_one_thread import BrokenDisk

parser = argparse.ArgumentParser()
for name in ("--config", "--data", "--port", "--socket"):
    parser.add_argument(name)
args = parser.parse_args()
with DiskMedium(args.data, base_of, ops=BrokenDisk()) as medium:
    listener = port_server.listen(Path(args.socket))
    store = open_store(medium, load_config(args.config), Refusing())
    serve(
        store,
        port=0,
        ready=lambda server: ready(server, signal.signal, server.stop),
        compactor=disk_compactor(store, args.data),
        port_server=port_server.PortServer(store, listener),
    )
"""


def test_a_sync_that_fails_exits_70_and_its_frame_is_not_acknowledged(
    tmp_path: Path, config: Path, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken, data = tmp_path / "broken", _data(tmp_path)
    monkeypatch.setenv(BROKEN, str(broken))
    command = [sys.executable, "-c", BROKEN_INGEST, "--socket", str(path)]
    ingest = IngestProcess(config, data, command=command)
    try:
        with PortClient.connected(path) as client:
            t = _now()
            assert client.report(labelled(t, "a")).refused == ()
            broken.touch()
            client.send(labelled(t + 1, "a"))
            with pytest.raises(StreamOver) as over:
                client.acknowledged()
            assert over.value.ended is None  # not a word
        assert ingest.proc.wait(DEADLINE) == 70
    finally:
        killed(ingest)
