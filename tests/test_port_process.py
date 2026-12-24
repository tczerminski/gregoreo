"""The port of a real `ingest`: a client on its socket, from another process.

What only a process can show: that a sample sent by it becomes a notification in
`deliver`'s journal, that a killed `ingest` loses nothing it acknowledged and starts
again on the socket it left, and the exit codes. Every wait is bounded.
"""

import contextlib
import http.client
import json
import random
import socket
import struct
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.facts.domain.port import (
    Block,
    LabelledSamples,
    LabelledSeries,
    RefusalCode,
    Samples,
)
from gregoreo.ingest.adapters.remote_write.http_ingest import WRITE_PATH
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.application.config import load_config
from tests.ingest_process import ROOT, IngestProcess
from tests.port_client import PortClient, Reporter, StreamOver, labelled, socket_directory
from tests.rw_reference import encode_write_request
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


def test_http_and_the_port_write_the_same_series_and_kills_repeat_and_lose_nothing(
    tmp_path: Path, config: Path, path: Path
) -> None:
    # Two senders of the same samples, as while senders move from HTTP to the port. A seed
    # chooses how much each has in flight and how many of the port's answers are read before
    # each kill. How far `ingest` got with the rest is its own affair, so the log is held to
    # what is true wherever a kill lands.
    (config / "shard.json").write_text(json.dumps({"segment_size": 4096}))
    data, start, chosen = _data(tmp_path), _now(), random.Random(79)
    hosts, kills, last = [f"h{n}" for n in range(5)], 12, 200
    ids: dict[str, int] = {}
    http_next = port_next = 0  # the first step each has to send, or to send again

    def value(step: int) -> float:
        return 0.95 if step % 7 == 0 else step / 1000  # an alert fires and resolves

    def by_labels(steps: range) -> LabelledSamples:
        samples = tuple((start + step, value(step)) for step in steps)
        return LabelledSamples(
            tuple(LabelledSeries(tuple({**SERIES, "host": h}.items()), samples) for h in hosts)
        )

    def by_id(steps: range) -> Samples:
        known = tuple(ids[h] for h in hosts)
        return Samples(
            tuple(Block(start + step, 0, (value(step),) * len(known), known) for step in steps)
        )

    def acknowledged(client: PortClient, steps: range) -> None:
        nonlocal port_next
        ack = client.acknowledged()
        # "Out of order" can mean "already written", by the other sender.
        assert {refusal.code for refusal in ack.refused} <= {RefusalCode.OUT_OF_ORDER}
        for host, (series, _) in zip(hosts, ack.series, strict=False):
            assert ids.setdefault(host, series) == series
        port_next = steps.stop

    def requested(ingest: IngestProcess, steps: range) -> http.client.HTTPConnection:
        """A request sent, its answer not waited for."""
        assert ingest.url is not None
        connection = http.client.HTTPConnection(
            ingest.url.removeprefix("http://"), timeout=DEADLINE
        )
        samples = tuple((start + step, value(step)) for step in steps)
        body = encode_write_request(
            [TimeSeries(tuple({**SERIES, "host": h}.items()), samples, 0) for h in hosts]
        )
        connection.request("POST", WRITE_PATH, body, {"Content-Encoding": "snappy"})
        return connection

    def answered(connection: http.client.HTTPConnection, steps: range) -> None:
        """Its answer, if one came: a 400 says that some were written before."""
        nonlocal http_next
        with (
            contextlib.closing(connection),
            contextlib.suppress(OSError, http.client.HTTPException),
        ):
            assert connection.getresponse().status in (204, 400)
            http_next = steps.stop

    def life(turns: int, *, killed_at_the_end: bool) -> int:
        """`ingest` from its start: `turns` with both ways in at once. Its exit code, or
        how many of the last turn's frames no answer was read for."""
        ingest = _ingest(config, data, path)
        try:
            with PortClient.connected(path) as client:
                for turn in range(turns):
                    sent: list[range] = []
                    for _ in range(chosen.randint(1, 4)):
                        first = sent[-1].stop if sent else port_next
                        steps = range(first, first + chosen.randint(1, 3))
                        # Labels until the ids are told, which they are again in each stream.
                        fresh = turn == 0 or chosen.random() < 0.1
                        client.send(by_labels(steps) if fresh else by_id(steps))
                        sent.append(steps)
                    more = range(http_next, http_next + chosen.randint(1, 6))
                    connection = requested(ingest, more)
                    dying = killed_at_the_end and turn == turns - 1
                    read = chosen.randrange(len(sent)) if dying else len(sent)
                    for steps in sent[:read]:
                        acknowledged(client, steps)
                    if dying:
                        ingest.kill9()
                        for steps in sent[read:]:  # what it still said before it died
                            with contextlib.suppress(StreamOver):
                                acknowledged(client, steps)
                    answered(connection, more)
                    if dying:
                        return len(sent) - read
                return ingest.terminate()
        finally:
            killed(ingest)

    unread = [life(chosen.randint(1, 6), killed_at_the_end=True) for _ in range(kills)]
    assert min(unread) >= 1, "a kill with nothing in flight"
    while min(http_next, port_next) < last:
        assert life(10, killed_at_the_end=False) == 0

    found: dict[int, list[tuple[int, float]]] = {}
    defined: dict[str, int] = {}
    for entry in disk_events(data):
        match entry.event:
            case SeriesDefined(series, labels):
                assert defined.setdefault(dict(labels.pairs)["host"], series) == series
            case SampleAppended(series, sample):
                found.setdefault(series, []).append((sample.timestamp, sample.value))
            case _:
                pass
    assert defined == ids
    written = max(http_next, port_next)
    expected_samples = [(start + step, value(step)) for step in range(written)]
    assert found == {ids[host]: expected_samples for host in hosts}
    assert max(int(p.stem) for p in (data / "wal").glob("*.seg")) > 0, "the log never rolled"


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
    wait = struct.pack("ll", int(DEADLINE), 0)  # a timeval: seconds, microseconds
    try:
        with PortClient.connected(path) as client:
            assert client.report(labelled(t, "a")).refused == ()
            for _ in range(200):
                flood.append(socket.socket(socket.AF_UNIX))
                # These connects come faster than `ingest` accepts, so its backlog (128) fills.
                # The kernel's own timeout waits for room then, and an `ingest` that never
                # makes any fails the test. `settimeout` makes the socket non-blocking, and
                # such a connect fails at once (EAGAIN).
                flood[-1].setsockopt(socket.SOL_SOCKET, socket.SO_SNDTIMEO, wait)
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
