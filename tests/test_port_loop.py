"""`ingest`'s one loop with both ways in: HTTP, the port, and the compaction between them.

`serve` runs on the test's own thread. What a test does, it does between two rounds: the
compactor's `step`, which the loop calls once a round, runs the next piece of the
test's script, up to its next `yield`. So there is no other thread and no wait, and a
round is exactly what the loop did between two pieces.
"""

import logging
import os
import selectors
import socket
from collections.abc import Callable, Generator, Iterator
from pathlib import Path
from typing import Any, NoReturn, override

import pytest

from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.compacted import Built
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.port_codec import OPENING, encode
from gregoreo.ingest.adapters.port import port_server
from gregoreo.ingest.adapters.remote_write import http_ingest
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure.compactor import Compactor
from tests.medium_tools import segments
from tests.port_client import NO_FACTS, PortClient, labelled, socket_directory
from tests.port_serving import received
from tests.serving import Exited, closes_of, exited, request
from tests.stores import medium_of, open_test_store, read_segment

type Script = Generator[None]

ROUNDS = 500  # far more than any script here takes


@pytest.fixture
def path() -> Iterator[Path]:
    with socket_directory() as directory:
        yield directory / "port"


@pytest.fixture(autouse=True)
def _never_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    """The loop's own wait finds what is there and no more: with nobody else to do
    anything meanwhile, to wait would be only that."""
    select = selectors.DefaultSelector.select
    monkeypatch.setattr(
        selectors.DefaultSelector, "select", lambda selector, _timeout=None: select(selector, 0)
    )


class _Build:
    """A segment's `.col`, built at once in this process, on a descriptor that is ready."""

    def __init__(self, store: TimeSeriesStore, start: int) -> None:
        self._built = compacted.build(store.log_id, start, read_segment(medium_of(store), start))
        self._output, child = os.pipe()
        os.close(child)

    def fileno(self) -> int:
        return self._output

    def poll(self) -> Built:
        os.close(self._output)
        return self._built

    def kill(self) -> None:
        os.close(self._output)


class _Scripted(Compactor):
    """The compactor of `store`, and after each of its steps the script's next piece."""

    def __init__(self, store: TimeSeriesStore) -> None:
        super().__init__(store, start_build=lambda start: _Build(store, start))
        self.script: Script
        self.server: http_ingest.IngestServer

    @override
    def step(self) -> None:
        super().step()
        if next(self.script, "over") == "over":
            self.server.stop()


def _serve(
    store: TimeSeriesStore,
    script: Callable[[http_ingest.IngestServer], Script],
    port: Any,
    **options: Any,
) -> None:
    """`serve` until `script` is over, or what it raises."""
    job = _Scripted(store)

    def ready(server: http_ingest.IngestServer) -> None:
        job.server, job.script = server, script(server)

    options = {"fail_stop": exited, "ready": ready, **options}
    http_ingest.serve(store, port=0, compactor=job, port_server=port, **options)


def _port(store: TimeSeriesStore, path: Path) -> port_server.PortServer:
    return port_server.PortServer(store, port_server.listen(path))


def _connected(path: Path, sent: bytes) -> socket.socket:
    client = socket.socket(socket.AF_UNIX)
    client.settimeout(0)  # before the connect: a full backlog fails, and does not hang
    client.connect(str(path))
    client.sendall(sent)
    return client


def _posted(server: http_ingest.IngestServer, body: str) -> socket.socket:
    client = socket.create_connection(("127.0.0.1", server.server_address[1]))
    client.sendall(request(body))
    client.settimeout(0)
    return client


def test_http_the_port_and_the_compaction_all_go_on(path: Path) -> None:
    # Two clients of the port, a third that stopped in the middle of a frame, and
    # senders over HTTP, all there at once; segments small enough to compact on the way.
    frames, medium = 12, MemoryMedium()
    store = open_test_store(medium, segment_size=512)
    rounds: list[list[str]] = [[]]
    append_batch = store.append_batch

    def noted(samples: Any) -> Any:
        batch = list(samples)
        rounds[-1].append(dict(batch[0][0]).get("host", "http"))
        return append_batch(batch)

    vars(store)["append_batch"] = noted
    compacted_at: list[int] = []

    def script(server: http_ingest.IngestServer) -> Script:
        half = _connected(path, OPENING + encode(labelled(1, "half"))[:-1])
        streams = [
            _connected(
                path, OPENING + b"".join(encode(labelled(t, h)) for t in range(1, frames + 1))
            )
            for h in ("a", "b")
        ]
        posts = [_posted(server, f"m {t} {t}\n") for t in range(1, frames + 1)]
        for n in range(ROUNDS):
            rounds.append([])
            if not compacted_at and any(name.endswith(".col") for name in segments(medium)):
                compacted_at.append(n)
            if sum(map(len, rounds)) == 3 * frames and compacted_at:
                break
            yield
        answers = [received(client) for client in (half, *streams, *posts)]
        for client in (half, *streams, *posts):
            client.close()
        assert answers[0] == (b"", False)
        assert all(ended is False for _, ended in answers[1:3])
        assert all(b" 204 " in answer for answer, _ in answers[3:])

    _serve(store, script, _port(store, path))
    served = [batch for batch in rounds if batch]
    assert sorted(h for batch in served for h in batch) == sorted(["a", "b", "http"] * frames)
    # Nobody has two turns in one round, and nobody waits for another to be done.
    assert all(len(set(batch)) == len(batch) for batch in served)
    assert len(served) <= frames + 3
    assert compacted_at, "no segment was compacted"
    assert compacted_at[0] < frames + 3, "the compaction waited for the clients"


def test_a_log_that_fails_under_a_frame_ends_the_process_with_no_acknowledgement(
    path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    medium = MemoryMedium()
    store = open_test_store(medium)
    closes = closes_of(store)
    stops: list[bool] = []
    clients: list[socket.socket] = []
    servers: list[http_ingest.IngestServer] = []

    def fail_stop() -> NoReturn:
        stops.append(True)
        raise Exited

    def script(server: http_ingest.IngestServer) -> Script:
        servers.append(server)
        clients.append(_connected(path, OPENING + encode(NO_FACTS)))
        yield from _rounds(3)
        assert received(clients[0])[0], "the first frame was never acknowledged"
        medium.fail_after(1)
        clients[0].sendall(encode(labelled(1, "a")))
        yield from _rounds(ROUNDS)

    port = _port(store, path)
    with pytest.raises(Exited):
        _serve(store, script, port, fail_stop=fail_stop)
    [client] = clients
    assert (received(client), stops, closes) == ((b"", False), [True], [])
    assert [r.levelno for r in caplog.records].count(logging.CRITICAL) == 1
    client.close()
    port.close()  # what the end of the process does, here and on the next line
    servers[0].server_close()


def _rounds(count: int) -> Script:
    for _ in range(count):
        yield


def test_a_client_gone_with_its_acknowledgement_is_no_failed_log(path: Path) -> None:
    store = open_test_store(MemoryMedium())

    def script(_server: http_ingest.IngestServer) -> Script:
        _connected(path, OPENING + encode(labelled(1, "a"))).close()
        yield from _rounds(5)
        left = _connected(path, OPENING + encode(labelled(1, "a")))
        yield from _rounds(5)
        assert received(left)[0]
        left.close()

    _serve(store, script, _port(store, path))


def test_a_stop_ends_the_streams_and_closes_the_store(path: Path) -> None:
    store = open_test_store(MemoryMedium())
    closes = closes_of(store)
    clients: list[socket.socket] = []

    def script(_server: http_ingest.IngestServer) -> Script:
        clients.append(_connected(path, OPENING))
        yield from _rounds(3)

    _serve(store, script, _port(store, path))
    [client] = clients
    assert (received(client), closes) == ((b"", True), [0])
    client.close()
    with pytest.raises(ConnectionRefusedError):
        PortClient.connected(path)


class _Other:
    """What `serve` calls of a port's server, on a socket of the test's."""

    def __init__(self) -> None:
        self.ours, self.its = socket.socketpair()
        self.served: list[tuple[Any, int]] = []
        self.closes = 0

    def register(self, selector: selectors.BaseSelector) -> None:
        selector.register(self.its, selectors.EVENT_READ, "its own")

    def serve(self, key: selectors.SelectorKey, mask: int) -> None:
        self.served.append((key.data, mask))
        self.its.recv(1)

    def close(self) -> None:
        self.closes += 1
        self.ours.close()
        self.its.close()


def test_the_port_is_served_what_it_registered_and_nothing_else() -> None:
    # Not the listener of HTTP, nor the output of a build.
    medium, port = MemoryMedium(), _Other()
    store = open_test_store(medium, segment_size=256)

    def script(server: http_ingest.IngestServer) -> Script:
        posts = [_posted(server, f"m {t} {t}\n") for t in range(1, 21)]
        yield from _rounds(60)
        assert any(name.endswith(".col") for name in segments(medium))
        assert port.served == []
        port.ours.sendall(b"x")
        yield from _rounds(2)
        for client in posts:
            client.close()

    _serve(store, script, port)
    assert port.served == [("its own", selectors.EVENT_READ)]
    assert port.closes == 1


def test_an_http_port_that_cannot_be_had_closes_the_port_too() -> None:
    store, port = open_test_store(MemoryMedium()), _Other()
    closes = closes_of(store)
    with (
        socket.create_server(("127.0.0.1", 0)) as taken,
        pytest.raises(OSError, match="in use"),
    ):
        http_ingest.serve(store, port=taken.getsockname()[1], port_server=port)
    assert (port.closes, closes) == (1, [0])
