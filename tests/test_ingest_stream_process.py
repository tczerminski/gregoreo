"""The gateway's stream over its own socket, to an `ingest` in a process of its own.

What the tests on one thread cannot show: a blocking send of frames larger than a socket
holds while the other side reads, and a stream that finds a killed `ingest` again.
"""

import json
import sys
import time
from collections.abc import Iterator
from functools import partial
from pathlib import Path

import pytest

from gregoreo.facts.domain import SampleAppended
from gregoreo.gateway.adapters.port.port_connection import connect
from gregoreo.gateway.application.ingest_stream import Accepted, IngestStream, Unknown, Unsettled
from tests.ingest_process import IngestProcess
from tests.port_client import socket_directory
from tests.stores import disk_events
from tests.test_end_to_end import CHECK, SERIES, killed

pytestmark = pytest.mark.process

LABELS = tuple(SERIES.items())
COUNT = 20_000  # one sample a millisecond: two frames of labels, or three of ids


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


def test_large_requests_and_a_killed_ingest_lose_and_repeat_nothing(
    tmp_path: Path, path: Path
) -> None:
    config, data = tmp_path / "config", tmp_path / "data"
    (config / "checks").mkdir(parents=True)
    (config / "checks" / "hot.json").write_text(json.dumps(CHECK))
    data.mkdir()
    start = int(time.time() * 1000) - 60_000  # inside the retention
    command = [sys.executable, "-m", "gregoreo", "ingest", "--socket", str(path)]
    requests = [
        [(LABELS, start + n, 0.5) for n in range(first, first + COUNT)]
        for first in (0, COUNT, 2 * COUNT)
    ]
    running: list[IngestProcess] = [IngestProcess(config, data, command=command)]
    stream = IngestStream(partial(connect, path, 10.0))
    try:
        assert stream.settle(requests[0]) == Accepted()
        assert stream.settle(requests[1]) == Accepted()
        running[0].kill9()
        assert isinstance(stream.settle(requests[2]), Unsettled)
        assert isinstance(stream.state(), Unknown)
        running.append(IngestProcess(config, data, command=command))
        assert stream.settle(requests[2]) == Accepted()
        assert stream.settle(requests[1]) == Accepted()  # a repeat: all of it is there
        assert running[1].terminate() == 0
    finally:
        stream.close()
        killed(*running)
    times = [
        e.event.sample.timestamp for e in disk_events(data) if isinstance(e.event, SampleAppended)
    ]
    assert times == [at for request in requests for _, at, _ in request]
