"""`ingest`'s one loop: one request at a time, one compaction step between requests.

What is pinned here, on real sockets with `serve` on a thread of its own:
- a request is written, checked, durable and answered before the next is read;
- a client that goes silent or goes away costs its own request only;
- what `append_batch` or a compaction step raises is fail-stop: one critical
  line and the exit, with no answer and no `close()`; an error while decoding
  is not, as it cannot have touched the store;
- a stop finishes the request in hand and closes the store;
- what the loop waits for: the listening socket and the build's output.

No test waits by sleeping: a gate in the store holds the loop where a test
needs it. `fail_stop` raises `Exited` here, which is no `Exception`:
socketserver swallows those, and the loop would go on.

The modules under test are imported as modules, so a member one of them lacks
fails the tests that use it, by name, and this file still collects.
"""

import contextlib
import inspect
import logging
import os
import selectors
import socket
import struct
import subprocess
import sys
import threading
import urllib.error
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, NoReturn, override

import pytest

import gregoreo.facts.infrastructure.wal as wal_module
from gregoreo.facts.domain import SampleAppended, SeriesDefined
from gregoreo.facts.domain.checks import AlertTransition, Check, Notification
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest import open_memory_store
from gregoreo.ingest.adapters.remote_write import http_ingest
from gregoreo.ingest.adapters.remote_write.http_ingest import PATH, WRITE_PATH, TextParser
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.infrastructure import compactor
from tests.background import in_background
from tests.ingest_process import ROOT
from tests.medium_tools import files
from tests.rw_reference import encode_write_request
from tests.serving import (
    WAIT,
    Exited,
    Gate,
    Samples,
    answer_to,
    closes_of,
    connect,
    connected,
    exited,
    post_body,
    raising,
    request,
    serving_store,
    start_serving,
)
from tests.stores import copied, disk_events, fd_path, memory_events, open_disk_store
from tests.test_broad_handlers import Dies

CPU = {"__name__": "cpu"}
_LOGGER = "gregoreo.ingest.adapters.remote_write.http_ingest"


@pytest.fixture(autouse=True)
def _clients_closed() -> Iterator[None]:
    """A test that fails has not closed its clients: closed here, or the
    finaliser's warning fails a later test in its place."""
    yield
    while connected:
        connected.pop().close()


class _Recorder:
    """A notifier that records what it was given."""

    def __init__(self) -> None:
        self.sent: list[Notification] = []

    def notify(self, notification: Notification) -> tuple[Receipt, ...]:
        self.sent.append(notification)
        return ()

    def hosts(self) -> list[str]:
        """The host of each notification: every one a transition."""
        found = []
        for sent in self.sent:
            assert isinstance(sent, AlertTransition), sent
            found.append(dict(sent.labels.pairs)["host"])
        return found


class _Compaction:
    """What the loop sees of a Compactor; `on_step` is the test's."""

    def __init__(self, on_step: Callable[[], None]) -> None:
        self.state = compactor.Compactor.State.IDLE
        self.output: int | None = None
        self.step = on_step
        self.closes = 0

    def waits_on(self) -> int | None:
        return self.output

    def close(self) -> None:
        self.closes += 1


def _held_loop() -> tuple[_Compaction, threading.Event, threading.Event]:
    """A compaction whose first step holds the loop: it, `held` and `release`.

    What clients send meanwhile is in the kernel before the loop can reach
    their connections, so a short request timeout never meets a good client
    that a slow machine kept from sending."""
    held, release = threading.Event(), threading.Event()

    def step() -> None:
        compaction.state = compactor.Compactor.State.IDLE
        held.set()
        assert release.wait(WAIT), "the test never released the loop"

    compaction = _Compaction(step)
    compaction.state = compactor.Compactor.State.WRITING  # a step is due at once
    return compaction, held, release


# --- the values ----------------------------------------------------------------------


def test_the_defaults() -> None:
    # A silent client holds up every other one, so five seconds, not thirty.
    # The backlog holds the senders that wait: one Prometheus alone opens
    # more connections at once than socketserver's default of 5.
    assert http_ingest.REQUEST_TIMEOUT == 5.0
    assert http_ingest.IngestServer.request_queue_size == 128
    defaults = {
        name: parameter.default
        for name, parameter in inspect.signature(http_ingest.serve).parameters.items()
    }
    assert defaults["timeout"] == 5.0
    assert defaults["fail_stop"] is http_ingest.exit_process
    assert defaults["compactor"] is None
    # And the timeout given is the one each connection has.
    assert http_ingest.handler(open_memory_store(MemoryMedium()), 1.5, exited).timeout == 1.5


def test_exit_process_ends_the_process_at_once_with_70() -> None:
    # No cleanup runs, neither `finally` nor atexit: nothing that hangs can
    # hold the exit. A process of its own, as it would end this one.
    script = (
        "import atexit\n"
        "from gregoreo.ingest.adapters.remote_write.http_ingest import exit_process\n"
        "atexit.register(print, 'atexit ran', flush=True)\n"
        "try:\n    exit_process()\n"
        "finally:\n    print('finally ran', flush=True)\n"
    )
    ended = subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        env={**os.environ, "PYTHONPATH": str(ROOT)},
        capture_output=True,
        timeout=3 * WAIT,
        check=False,
    )
    assert (ended.returncode, ended.stdout, ended.stderr) == (70, b"", b"")


# --- one request at a time ---------------------------------------------------------------


def test_a_request_is_written_checked_and_answered_before_the_next() -> None:
    recorder = _Recorder()
    store = open_memory_store(
        MemoryMedium(), [Check("hot", CPU, 70.0, independent_by=["host"])], recorder
    )
    append_batch = store.append_batch
    entered, queued, answered = threading.Event(), threading.Event(), threading.Event()
    steps: list[str] = []

    def one_at_a_time(samples: Samples) -> BatchResult:
        steps.append("in")
        if not entered.is_set():
            entered.set()
            assert queued.wait(WAIT), "the second request was never sent"
        else:
            assert answered.wait(WAIT), "written before the first request was answered"
        result = append_batch(samples)
        steps.append("out")
        return result

    vars(store)["append_batch"] = one_at_a_time
    with serving_store(store) as (_, server, _):
        first = connect(server, request('cpu{host="a"} 99 1\n'))
        assert entered.wait(WAIT)
        second = connect(server, request('cpu{host="b"} 99 1\n'))
        queued.set()
        assert b" 204 " in answer_to(first)
        # The second is held until `answered`: what was sent is the first's.
        assert recorder.hosts() == ["a"]
        answered.set()
        assert b" 204 " in answer_to(second)
        assert recorder.hosts() == ["a", "b"]
    assert steps == ["in", "out"] * 2  # one batch per request, never two at once


def test_many_concurrent_clients_each_answered_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """16 clients x 50 requests. Each gets one answer, and when it does, its sample
    is in a record that was synced already.

    How "durable" is seen: the WAL's sync is wrapped to note the segment's
    size after each of its syncs (one segment from 0, and an LSN is a byte
    offset, so everything before that size is on disk; the catalog's and
    the audit's syncs are of other files). A client, once answered, reads
    the newest such point; the record holding its sample must start before
    it.
    """
    synced: list[int] = []
    sync = wal_module.sync

    def noting(fd: int) -> None:
        sync(fd)
        if fd_path(fd).endswith(".seg"):
            synced.append(os.fstat(fd).st_size)

    monkeypatch.setattr(wal_module, "sync", noting)
    path = tmp_path / "data"
    clients, requests = 16, 50
    start = threading.Barrier(clients)

    def client(url: str, c: int) -> list[tuple[int, int, int]]:
        """Each request's number, its status, and what was synced at its answer."""
        start.wait(WAIT)
        answers = []
        for r in range(requests):
            status, _ = post_body(url, f'load{{client="{c}"}} {r} {r + 1}\n')
            answers.append((r, status, synced[-1]))
        return answers

    with serving_store(open_disk_store(path)) as (url, _, _):
        sending = [in_background(client, url, c) for c in range(clients)]
        answers = [future.result(6 * WAIT) for future in sending]

    assert {status for of_one in answers for _, status, _ in of_one} == {204}
    recorded = disk_events(path)
    client_of = {
        r.event.series_id: int(dict(r.event.labels.pairs)["client"])
        for r in recorded
        if isinstance(r.event, SeriesDefined)
    }
    written: dict[tuple[int, int], int] = {}  # (client, request) -> the LSN of its sample
    for r in recorded:
        if isinstance(r.event, SampleAppended):
            key = client_of[r.event.series_id], int(r.event.sample.value)
            assert key not in written, f"{key} written twice"
            written[key] = r.lsn
    assert len(written) == clients * requests
    for c, of_one in enumerate(answers):
        for req, _, durable in of_one:
            assert written[c, req] < durable, f"client {c} request {req} answered before its sync"


def test_every_call_of_the_store_is_on_the_thread_that_serves(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = open_memory_store(MemoryMedium())
    calls: list[tuple[str, threading.Thread]] = []

    def noted(name: str) -> Callable[..., Any]:
        method = getattr(store, name)

        def called(*args: Any) -> Any:
            calls.append((name, threading.current_thread()))
            return method(*args)

        return called

    names = ("append_batch", "status_view", "close")
    for name in names:
        monkeypatch.setattr(store, name, noted(name))
    with serving_store(store) as (url, _, _):
        sending = [in_background(post_body, url, f'cpu{{host="{i}"}} 1 1') for i in range(8)]
        assert [future.result(WAIT) for future in sending] == [(204, "")] * 8
        with urllib.request.urlopen(url + "/status", timeout=WAIT) as r:
            assert r.status == 200
    assert {name for name, _ in calls} == set(names)
    assert len({thread for _, thread in calls}) == 1


# --- a client that goes silent, or goes away -------------------------------------------------


@pytest.mark.parametrize(
    "sent", [b"", b"POST /api", b"POST " + PATH.encode() + b" HTTP/1.0\r\nContent-Le"]
)
def test_a_silent_connection_is_dropped_and_the_next_request_served(sent: bytes) -> None:
    store = open_memory_store(MemoryMedium())
    compaction, held, release = _held_loop()
    with serving_store(store, timeout=0.2, compactor=compaction) as (_, server, _):
        assert held.wait(WAIT)
        silent = connect(server, sent)
        after = connect(server, request("after 1 1\n"))
        release.set()
        assert b" 204 " in answer_to(after)
        assert answer_to(silent) == b""


def test_a_body_that_stops_halfway_is_dropped_and_writes_nothing() -> None:
    # What came is whole lines: a server that made do with them would write them.
    store = open_memory_store(MemoryMedium())
    gate = Gate(store)
    gate.release.set()
    compaction, held, release = _held_loop()
    with serving_store(store, timeout=0.2, compactor=compaction) as (_, server, _):
        assert held.wait(WAIT)
        stalled = connect(server, request("half 1 1\nhalf 2 2\n", declared=100))
        after = connect(server, request("after 1 1\n"))
        release.set()
        assert b" 204 " in answer_to(after)
        assert answer_to(stalled) == b""
        assert store.latest({"__name__": "half"}) == []
    assert gate.calls == 1


_WRITE_REQUEST = encode_write_request([TimeSeries((("__name__", "m"),), ((1000, 1.0),), 0)])


@pytest.mark.parametrize(
    ("target", "body", "sent"),
    [
        pytest.param(PATH, b"m 1 1000", 6, id="text, cut to a valid line"),
        pytest.param(WRITE_PATH, _WRITE_REQUEST, len(_WRITE_REQUEST) - 1, id="remote write"),
        pytest.param(
            f"{WRITE_PATH}?get_vm_proto_version=1", _WRITE_REQUEST, 0, id="cut to vmagent's probe"
        ),
    ],
)
def test_a_body_cut_short_is_a_client_gone_and_writes_nothing(
    target: str, body: bytes, sent: int, caplog: pytest.LogCaptureFixture
) -> None:
    # Cut to `m 1 10`, the first is a sample nobody sent. No answer, not a 400:
    # Prometheus drops a batch on a 400, and resends on a lost connection.
    # Half-closed, not closed: the client still reads, so it would see an answer.
    medium = MemoryMedium()
    encoding = "" if target == PATH else "Content-Encoding: snappy\r\n"
    header = f"POST {target} HTTP/1.0\r\n{encoding}Content-Length: {len(body)}\r\n\r\n".encode()
    with (
        caplog.at_level(logging.INFO, logger=_LOGGER),
        serving_store(open_memory_store(medium)) as (url, server, _),
    ):
        cut = connect(server, header + body[:sent])
        cut.shutdown(socket.SHUT_WR)
        answer = answer_to(cut)
        gone = [r.getMessage() for r in caplog.records if r.name == _LOGGER]
        assert post_body(url, "after 1 1") == (204, "")
    events = [r.event for r in memory_events(medium)]
    written = [dict(e.labels.pairs)["__name__"] for e in events if isinstance(e, SeriesDefined)]
    assert (answer, written) == (b"", ["after"])
    assert len(gone) == 1
    assert "127.0.0.1" in gone[0]


@pytest.mark.parametrize("how", ["silent", "stalled", "cut"])
def test_a_request_never_whole_leaves_the_medium_as_it_was(how: str) -> None:
    # Byte for byte, not only without its samples: of a series already
    # known, so that a sample written would need no other record. /health is
    # answered after all that the dropped request did.
    medium = MemoryMedium()
    store = open_memory_store(medium)
    store.append_batch([(CPU, 1, 1.0)])
    before = files(medium)
    compaction, held, release = _held_loop()
    with serving_store(store, timeout=0.2, compactor=compaction) as (url, server, _):
        assert held.wait(WAIT)
        whole_lines = request("cpu 2 2\ncpu 3 3\n", declared=100)
        dropped = connect(server, b"" if how == "silent" else whole_lines)
        if how == "cut":
            dropped.shutdown(socket.SHUT_WR)
        release.set()
        assert answer_to(dropped) == b""
        with urllib.request.urlopen(url + "/health", timeout=WAIT) as r:
            assert r.read() == b"OK"
        assert files(medium) == before


def test_a_client_gone_during_its_write_leaves_durable_samples_and_a_resend_is_a_duplicate() -> (
    None
):
    medium = MemoryMedium()
    store = open_memory_store(medium)
    gate = Gate(store)
    with serving_store(store) as (url, server, _):
        client = connect(server, request("gone 1 1\n"))
        assert gate.entered.wait(WAIT)
        # Gone without reading the answer: a reset (linger 0), not a polite close.
        client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        client.close()
        gate.release.set()
        assert post_body(url, "gone 1 1\n") == (204, "")
    [written, resent] = gate.results
    assert written.lsns[0] is not None
    assert resent.lsns == (None,)
    assert resent.duplicates == (0,)
    after = memory_events(medium)
    assert sum(isinstance(r.event, SampleAppended) for r in after) == 1


def test_a_connection_gone_before_it_is_accepted_does_not_block_the_loop() -> None:
    # `handle_request` waits for a connection once more by itself. The loop
    # calls it when one waited, but it may be gone by then: with socketserver's
    # default timeout (None) the loop would block there for good, deaf to a
    # stop and to the compaction. Here none ever came, which is the same to it.
    handler = http_ingest.handler(open_memory_store(MemoryMedium()), 1.0, exited)
    with http_ingest.IngestServer(("127.0.0.1", 0), handler) as server:
        assert server.timeout == 0
        in_background(server.handle_request).result(WAIT)


def test_a_client_gone_is_one_log_line_other_errors_keep_the_traceback(
    caplog: pytest.LogCaptureFixture, capsys: pytest.CaptureFixture[str]
) -> None:
    with serving_store(open_memory_store(MemoryMedium())) as (_, server, _):
        for gone in (ConnectionResetError("reset"), BrokenPipeError("pipe"), TimeoutError("slow")):
            with caplog.at_level(logging.INFO, logger=_LOGGER):
                try:
                    raise gone
                except OSError:
                    with socket.socket() as request:
                        server.handle_error(request, ("10.0.0.1", 1234))
        assert capsys.readouterr().err == ""
        assert len(caplog.records) == 3
        assert all("10.0.0.1" in r.getMessage() and not r.exc_info for r in caplog.records)
        try:
            raise ValueError("a bug")
        except ValueError:
            with socket.socket() as request:
                server.handle_error(request, ("10.0.0.1", 1234))
        assert "Traceback" in capsys.readouterr().err


# --- fail-stop ---------------------------------------------------------------------------------


class _Unprintable(Exception):
    """An error that cannot be put into words: its `repr` and `str` raise."""

    @override
    def __repr__(self) -> str:
        raise RuntimeError("a __repr__ that raises")

    @override
    def __str__(self) -> str:
        raise RuntimeError("a __str__ that raises")


def _critical(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.levelno == logging.CRITICAL]


@pytest.mark.parametrize(
    "error", [OSError(5, "Input/output error"), _Unprintable()], ids=["error", "unprintable"]
)
def test_an_append_that_raises_is_fail_stop(
    caplog: pytest.LogCaptureFixture, error: Exception
) -> None:
    # The exit comes at once: no answer, no `close()` (either could hang on
    # the disk that failed), and nobody else's request. An error whose `repr`
    # raises must not cost the exit in the middle of reporting it.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    gate = Gate(store, then=raising(error))
    stops: list[bool] = []

    def fail_stop() -> NoReturn:
        stops.append(True)
        raise Exited

    server, serving = start_serving(store, fail_stop=fail_stop)
    failing = connect(server, request("m 1 1\n"))
    assert gate.entered.wait(WAIT)
    waiting = connect(server, request("m 2 2\n"))
    gate.release.set()
    with pytest.raises(Exited):
        serving.result(WAIT)
    server.server_close()  # what the end of the process does
    assert answer_to(failing) == b""
    assert answer_to(waiting) == b""
    assert stops == [True]
    assert closes == []
    assert gate.calls == 1
    assert len(_critical(caplog)) == 1
    if isinstance(error, OSError):
        assert "Input/output error" in caplog.text


def test_a_log_line_that_cannot_be_written_does_not_cost_the_exit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # What the handler raises in place of the exit would be one more error of
    # one request to socketserver, and the loop would serve on from memory
    # that is half applied.
    class Broken(logging.Handler):
        @override
        def emit(self, record: logging.LogRecord) -> None:
            raise RuntimeError("a log handler that raises")

    monkeypatch.setattr(logging.getLogger(_LOGGER), "handlers", [Broken()])
    store = open_memory_store(MemoryMedium())
    Gate(store, then=raising(OSError(5, "Input/output error"))).release.set()
    server, serving = start_serving(store)
    failing = connect(server, request("m 1 1\n"))
    with pytest.raises(Exited):
        serving.result(WAIT)
    server.server_close()
    assert answer_to(failing) == b""


def test_a_compaction_step_that_raises_is_fail_stop(caplog: pytest.LogCaptureFixture) -> None:
    # On an idle store, right from the start: a disk error creating the
    # `.col` of a backlog the last run left.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    compaction = _Compaction(raising(OSError(28, "No space left on device")))
    stops: list[bool] = []

    def fail_stop() -> NoReturn:
        stops.append(True)
        raise Exited

    server, serving = start_serving(store, fail_stop=fail_stop, compactor=compaction)
    with pytest.raises(Exited):
        serving.result(WAIT)
    server.server_close()
    assert stops == [True]
    assert closes == []
    assert compaction.closes == 0
    assert len(_critical(caplog)) == 1
    assert "No space left on device" in caplog.text


@pytest.mark.parametrize("where", ["append", "compaction step"])
def test_what_ends_the_process_is_no_log_failure(
    caplog: pytest.LogCaptureFixture, where: str
) -> None:
    # A log failure is an `Exception`; what is not one (Dies, as SystemExit is)
    # leaves the loop as it is, and is not reported as a failed log.
    store = open_memory_store(MemoryMedium())
    compaction = None
    if where == "append":
        Gate(store, then=raising(Dies("a write that ends the process"))).release.set()
    else:
        compaction = _Compaction(raising(Dies("a step that ends the process")))
    server, serving = start_serving(store, compactor=compaction)
    client = connect(server, request("m 1 1\n"))
    with pytest.raises(Dies):
        serving.result(WAIT)
    server.server_close()
    client.close()
    assert _critical(caplog) == []


def test_a_log_that_fails_inside_a_request_recovers_and_a_resend_completes_it() -> None:
    """A request of 4,000 samples needs a few 64 KiB records. The second write
    fails: some of the request is durable, the store's memory half applied.
    A restart and a resend leave each sample in the WAL once."""
    medium = MemoryMedium()
    store = open_memory_store(medium)
    body = "".join(f"load {t} {t}\n" for t in range(1, 4001))
    gate = Gate(store, then=lambda: medium.fail_after(2))
    gate.release.set()
    server, serving = start_serving(store)
    failing = connect(server, request(body))
    with pytest.raises(Exited):
        serving.result(WAIT)
    server.server_close()
    failing.close()

    after = medium.crash()
    durable = sum(isinstance(r.event, SampleAppended) for r in memory_events(copied(after)))
    assert 0 < durable < 4000, "the failure should fall inside the request"
    with serving_store(open_memory_store(after)) as (url, _, _):
        assert post_body(url, body) == (204, "")
    samples = Counter(
        r.event.sample.timestamp
        for r in memory_events(after)
        if isinstance(r.event, SampleAppended)
    )
    assert samples == Counter(range(1, 4001))


def test_an_error_while_decoding_is_no_log_failure(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    # A bug in a decoder cannot have touched the store: a traceback and a
    # dropped connection for that sender, and the process goes on.
    def broken(*_: object) -> NoReturn:
        raise ZeroDivisionError("a bug in the decoder")

    monkeypatch.setattr(http_ingest, "decode_write_request", broken)
    with serving_store(open_memory_store(MemoryMedium())) as (url, server, _):
        request = f"POST {WRITE_PATH} HTTP/1.0\r\nContent-Length: 1\r\n\r\nx".encode()
        assert answer_to(connect(server, request)) == b""
        printed = capsys.readouterr().err
        assert "Traceback" in printed
        assert "a bug in the decoder" in printed
        assert post_body(url, "after 1 1") == (204, "")


# --- the stop -----------------------------------------------------------------------------------


def test_stop_finishes_the_request_in_hand_then_closes_the_store() -> None:
    medium = MemoryMedium()
    store = open_memory_store(medium)
    closes = closes_of(store)
    gate = Gate(store)
    server, serving = start_serving(store)
    in_hand = connect(server, request("m 1 1\n"))
    assert gate.entered.wait(WAIT)
    waiting = connect(server, request("m 2 2\n"))
    server.stop()
    server.stop()  # a second signal asks again: harmless
    assert closes == []
    gate.release.set()
    assert b" 204 " in answer_to(in_hand)
    serving.result(WAIT)
    assert answer_to(waiting) == b""  # its sender resends it to the next process
    assert gate.calls == 1
    assert closes == [0]
    after = memory_events(medium)
    assert [r.event.sample.value for r in after if isinstance(r.event, SampleAppended)] == [1.0]


def test_a_log_failure_in_the_last_request_is_fail_stop_all_the_same() -> None:
    # A stop asked for meanwhile does not make a tidy end of it: the store is not
    # closed from memory that is half applied, and the exit says 70, not 0.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    gate = Gate(store, then=raising(OSError(5, "Input/output error")))
    server, serving = start_serving(store)
    failing = connect(server, request("m 1 1\n"))
    assert gate.entered.wait(WAIT)
    server.stop()
    gate.release.set()
    with pytest.raises(Exited):
        serving.result(WAIT)
    server.server_close()
    assert answer_to(failing) == b""
    assert closes == []


def test_stop_before_the_loop_starts_stops_it() -> None:
    # A signal between the bind and the loop: `ready` installs the handlers.
    # Not one round is taken: it would start a build only to kill it.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    steps: list[str] = []
    options: dict[str, Any] = {"compactor": _Compaction(lambda: steps.append("step"))}
    in_background(
        http_ingest.serve,
        store,
        port=0,
        ready=lambda server: server.stop(),
        fail_stop=exited,
        **options,
    ).result(WAIT)
    assert steps == []
    assert closes == [0]


def test_a_port_in_use_closes_the_store_and_raises() -> None:
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    with socket.create_server(("127.0.0.1", 0)) as taken:
        port = taken.getsockname()[1]
        with pytest.raises(OSError, match="in use"):
            in_background(http_ingest.serve, store, port=port, fail_stop=exited).result(WAIT)
    assert closes == [0]


def test_a_bind_that_fails_with_no_os_error_closes_the_store_and_raises() -> None:
    # A port no socket can have is an OverflowError. The store is `serve`'s by
    # then, whatever the error: nobody else would close it.
    store = open_memory_store(MemoryMedium())
    closes = closes_of(store)
    with pytest.raises(OverflowError):
        in_background(http_ingest.serve, store, port=70_000, fail_stop=exited).result(WAIT)
    assert closes == [0]


# --- the compaction, between requests ------------------------------------------------------------


@pytest.fixture
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float | None]:
    """Every timeout the loop gave its selector. A wait that would end by itself
    is stretched past the test's own: only something to do wakes the loop, so
    no test here passes on the half-second tick.

    `_woken_and_stopped` ends such a loop."""
    asked: list[float | None] = []
    select = selectors.DefaultSelector.select

    def stretched(selector: selectors.DefaultSelector, timeout: float | None = None) -> Any:
        asked.append(timeout)
        return select(selector, 0 if timeout == 0 else 2 * WAIT)

    monkeypatch.setattr(selectors.DefaultSelector, "select", stretched)
    return asked


def _woken_and_stopped(server: http_ingest.IngestServer) -> None:
    server.stop()
    # Refused if the loop saw the stop first, at the end of a round.
    with contextlib.suppress(ConnectionError):
        socket.create_connection(("127.0.0.1", server.server_address[1]), timeout=WAIT).close()


def test_one_step_is_done_between_two_requests() -> None:
    # A waiting request goes first: a `.col` is never written as one block.
    done: list[str] = []
    store = open_memory_store(MemoryMedium())
    gate = Gate(store, then=lambda: done.append("request"))
    compaction = _Compaction(lambda: done.append("step"))
    compaction.state = compactor.Compactor.State.WRITING  # always more to write
    with serving_store(store, compactor=compaction) as (_, server, _):
        clients = [connect(server, request("m 1 1\n"))]
        assert gate.entered.wait(WAIT)
        clients += [connect(server, request(f"m {t} {t}\n")) for t in (2, 3)]
        append_batch = store.append_batch

        def noted(samples: Samples) -> BatchResult:
            done.append("request")
            return append_batch(samples)

        vars(store)["append_batch"] = noted
        gate.release.set()
        assert all(b" 204 " in answer_to(client) for client in clients)
    first = done.index("request")
    assert done[first : first + 5] == ["request", "step", "request", "step", "request"]
    assert compaction.closes == 1


def test_a_request_that_came_during_a_step_goes_before_the_next_step() -> None:
    done: list[str] = []
    entered, release = threading.Event(), threading.Event()

    def step() -> None:
        done.append("step")
        entered.set()
        assert release.wait(WAIT), "the test never released the step"

    store = open_memory_store(MemoryMedium())
    Gate(store, then=lambda: done.append("request")).release.set()
    compaction = _Compaction(step)
    compaction.state = compactor.Compactor.State.WRITING  # a step is due at once
    with serving_store(store, compactor=compaction) as (_, server, _):
        assert entered.wait(WAIT)
        client = connect(server, request("m 1 1\n"))
        release.set()
        assert b" 204 " in answer_to(client)
    assert done[:2] == ["step", "request"]


def test_a_request_that_wakes_the_loop_goes_before_a_step(waits: list[float | None]) -> None:
    # A step may be a slice of a `.col`, four syncs: whoever comes to an idle
    # loop does not wait behind one.
    done: list[str] = []
    store = open_memory_store(MemoryMedium())
    Gate(store, then=lambda: done.append("request")).release.set()
    compaction = _Compaction(lambda: done.append("step"))
    with serving_store(store, compactor=compaction) as (url, server, _):
        assert post_body(url, "m 1 1") == (204, "")
        _woken_and_stopped(server)
    assert done[:2] == ["request", "step"]
    assert set(waits) == {0.5}


def test_a_request_is_served_while_a_build_says_nothing() -> None:
    output, child = os.pipe()
    compaction = _Compaction(lambda: None)
    compaction.output = output
    compaction.state = compactor.Compactor.State.BUILDING
    try:
        with serving_store(open_memory_store(MemoryMedium()), compactor=compaction) as (url, _, _):
            assert post_body(url, "m 1 1") == (204, "")
    finally:
        os.close(output)
        os.close(child)


def test_the_loop_wakes_on_the_output_of_each_build(waits: list[float | None]) -> None:
    # Two builds, one after the other, on one descriptor: a kernel gives the
    # next pipe the number the last one freed, so a build that ended must have
    # left the selector.
    output, child = os.pipe()
    steps = threading.Semaphore(0)

    def step() -> None:
        if compaction.output is None:
            compaction.output = output
            compaction.state = compactor.Compactor.State.BUILDING
        else:
            assert os.read(output, 1) == b"x"  # blocks if nothing was ready: never here
            compaction.output = None
            compaction.state = compactor.Compactor.State.IDLE
        steps.release()

    compaction = _Compaction(step)
    try:
        with serving_store(open_memory_store(MemoryMedium()), compactor=compaction) as (
            url,
            server,
            _,
        ):
            for _ in range(2):
                assert post_body(url, "") == (204, "")  # wakes the idle loop: a build starts
                assert steps.acquire(timeout=WAIT)
                os.write(child, b"x")
                assert steps.acquire(timeout=WAIT), "the build's output woke nobody"
            _woken_and_stopped(server)
    finally:
        os.close(output)
        os.close(child)
    # And the wait is bounded: how late a stop or a build's timeout is seen.
    assert set(waits) == {0.5}


def test_the_loop_does_not_wait_while_there_is_a_col_to_write(waits: list[float | None]) -> None:
    left = [3]
    written = threading.Event()

    def step() -> None:
        if compaction.state is compactor.Compactor.State.IDLE:
            compaction.state = compactor.Compactor.State.WRITING
            return
        left[0] -= 1
        if left[0] == 0:
            compaction.state = compactor.Compactor.State.IDLE
            vars(compaction)["step"] = lambda: None
            written.set()

    compaction = _Compaction(step)
    with serving_store(open_memory_store(MemoryMedium()), compactor=compaction) as (url, server, _):
        assert post_body(url, "") == (204, "")  # one request, then none
        assert written.wait(WAIT), "the loop waited with a slice to write"
        _woken_and_stopped(server)
    assert set(waits) == {0, 0.5}


# --- the text parser's cache -----------------------------------------------------------------------


@pytest.mark.parametrize(
    ("scrapers", "line"),
    [
        (None, 'm{a="1"}'),
        # A scrapers' config, and a replica's sample: the one path that removes a label
        # (the replica label, ADR 0034) on its way into the store.
        (ScrapersConfig(), 'm{a="1",gregoreo_cluster="c",__replica__="r1"}'),
    ],
)
def test_cached_label_sets_are_not_changed_by_writing(
    scrapers: ScrapersConfig | None, line: str
) -> None:
    """The text parser's cache outlives a request, and its label dicts go to the
    store as they are: nothing on the way may change them, or the next
    request with that label set would get other labels."""
    parser = TextParser()
    with open_memory_store(MemoryMedium(), scrapers=scrapers) as store:
        samples, _ = parser.parse(f"{line} 1 1\n", now_ms=0)
        [(labels, _, _)] = samples
        sent = dict(labels)
        store.append_batch(samples)
        again, _ = parser.parse(f"{line} 2 2\n", now_ms=0)
        assert again[0][0] is labels
        assert labels == sent
        # The sample was written (the replica label stripped), so the
        # path that could change the dict was taken.
        stored = [dict(found.pairs) for _, found, _ in store.latest({"__name__": "m"})]
        assert stored == [{k: v for k, v in sent.items() if k != "__replica__"}]
