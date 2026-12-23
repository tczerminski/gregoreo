"""Real senders in containers: Prometheus and vmagent writing to a real gregoreo.

docs/adr/0024, "Real senders". The unit tests prove that gregoreo agrees
with the remote write spec and with reference libraries; these prove it
agrees with the senders themselves: their retries, their queues, vmagent's
protocol choice, Prometheus' answer to a 415. That is where a spec and an
implementation drift.

How to run (excluded by default: `addopts` has `-m "not containers"`):

    uv run pytest -m containers --no-cov

`--no-cov`: these tests are outside the 100% branch gate, as the fuzz file
is (ADR 0024); a run of them alone would fail it.

They need a container runtime and skip, with the reason, when none answers
(`GREGOREO_IT_REQUIRE_RUNTIME=1` makes that a failure, as CI does).
testcontainers finds it as the `docker` Python client does: `DOCKER_HOST`,
else the default socket. With Docker (CI, Docker Desktop) nothing is to set.
With Podman, point `DOCKER_HOST` at its socket and turn Ryuk off (the
reaper container often fails on Podman; every container here is removed by
its fixture anyway):

    export DOCKER_HOST="unix://$(podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}')"
    export TESTCONTAINERS_RYUK_DISABLED=true

The senders reach gregoreo and the scrape target on the host; see
`_host_address` for how, and `GREGOREO_IT_HOST` to override it.

They take real time (scrapes and sends happen at 1 s intervals), but never
sleep for a fixed time: `eventually` polls a condition with a deadline.
"""

import functools
import http.client
import itertools
import json
import os
import struct
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from email.message import Message
from http.server import HTTPServer
from pathlib import Path
from typing import Any, NoReturn, override

import docker
import pytest
from docker.errors import DockerException
from testcontainers.core.container import DockerContainer

from gregoreo.facts.domain import (
    CheckQuarantined,
    DeliveryFailing,
    DeliveryRestored,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SeriesDefined,
)
from gregoreo.facts.domain.audit import (
    CheckQuarantinedEntry,
    ConfigEntry,
    DeliveredEntry,
    DeliveryFailingEntry,
    DeliveryRestoredEntry,
    PhaseEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks import AlertChanged, Cause, Notification, SeriesPhaseChanged
from gregoreo.facts.domain.delivery import Delivered, Receipt
from gregoreo.facts.domain.events import ConfigApplied, Recorded
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.remote_write.http_ingest import (
    WRITE_PATH,
    Refused,
    decode_write_request,
    serve,
)
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.application.config import Config, load_config
from gregoreo.ingest.application.delivery import Notifier
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure.compactor import disk_compactor
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.containers.targets import MetricsTarget
from tests.stores import locked_reader

# Pinned by version and digest, as the actions in ci.yml are: a tag can be
# moved, a digest can't. The digest is the multi-arch index's, so the same
# pin runs on arm64 (a Mac) and amd64 (CI). The newest releases on 2026-12-11.
PROMETHEUS_IMAGE = (
    "docker.io/prom/prometheus:v3.17.0"
    "@sha256:a6f2ddb4d32d78318cb4b13444db5bc15121785be19b74599ae1067a9a20761c"
)
VMAGENT_IMAGE = (
    "docker.io/victoriametrics/vmagent:v1.158.0"
    "@sha256:3eeb7e7607687d926a2d70379575e0e087715a61a1d779c5e808ab7ca87c69d3"
)
# The last vmagent that asks `?get_vm_proto_version=1` before its first
# write (ADR 0033): pinned to check that the probe's answer switches it to
# zstd. Released 2025-04-04.
VMAGENT_PROBING_IMAGE = (
    "docker.io/victoriametrics/vmagent:v1.115.0"
    "@sha256:d564816bfef75b275c4032d681e4b5a8b9f8b3c1ca5381c40612a70bdb17afda"
)

# A real exporter, for what a target that isn't ours sends: about 640 series of
# a Linux host (here the container's VM), counters and gauges with the
# values real machines have. Only for sizes (test_compacted_size.py): no
# test asserts what it serves. The newest release on 2026-12-12.
NODE_EXPORTER_IMAGE = (
    "docker.io/prom/node-exporter:v1.13.1"
    "@sha256:7296504d4ada44b7d7ab4431e27e9f9900d8488f8d55842f4b12ae2704e16dfe"
)

JOB = "t"
# How long a test waits for a condition that should hold within seconds:
# only ever reached by a test that is already failing.
DEADLINE_S = 60.0

# --- the container runtime ---------------------------------------------------------


@functools.cache
def _runtime() -> tuple[str | None, bool]:
    """(why containers can't run, or None; whether the runtime is Podman)."""
    try:
        client = docker.from_env()
        try:
            version = client.version()
        finally:
            client.close()
    # No socket, no daemon, a refused connection: all "absent".
    except (DockerException, OSError) as error:
        return f"no container runtime answers ({error.__class__.__name__}: {error})", False
    names = " ".join(str(c.get("Name", "")) for c in version.get("Components", []))
    return None, "podman" in names.lower()


@functools.cache
def _host_address() -> tuple[str, dict[str, str]]:
    """(the name containers reach the host by, the extra_hosts that makes it resolve).

    gregoreo and the scrape target run in the test process, on the host, so
    each container needs a name for the host. Options:
    - `host.docker.internal` with `extra_hosts={"host.docker.internal":
      "host-gateway"}`: Docker resolves `host-gateway` to the host (on
      Linux, the bridge's gateway; Docker Desktop has its own). Podman 5 on
      a Mac refuses it ("host containers internal IP address is empty")
      and fails the container's start.
    - `host.containers.internal`: Podman's own name for the host, in every
      container's /etc/hosts with no flag. Docker doesn't know it.
    - the bridge gateway's IP: Linux only, and found by inspecting a network.
    So the runtime decides, as it reports itself: Podman gets its own name
    and no extra host, anything else gets `host.docker.internal` with
    `host-gateway`. `GREGOREO_IT_HOST` overrides the name (and then no extra
    host is added), for a runtime that is neither.
    """
    override = os.environ.get("GREGOREO_IT_HOST")
    if override:
        return override, {}
    _, podman = _runtime()
    if podman:
        return "host.containers.internal", {}
    return "host.docker.internal", {"host.docker.internal": "host-gateway"}


@pytest.fixture(scope="session")
def host_alias() -> str:
    """The host's name in containers; skips the test without a runtime.

    `GREGOREO_IT_REQUIRE_RUNTIME=1` makes no runtime a failure instead: CI's
    containers job sets it, or a Docker that went missing there would turn
    the job green with every test skipped."""
    reason, _ = _runtime()
    if reason is not None:
        if os.environ.get("GREGOREO_IT_REQUIRE_RUNTIME") == "1":
            pytest.fail(f"GREGOREO_IT_REQUIRE_RUNTIME=1, but {reason}")
        pytest.skip(reason)
    return _host_address()[0]


# --- waiting ------------------------------------------------------------------------


def eventually[T](
    predicate: Callable[[], T], timeout_s: float = DEADLINE_S, what: str = "the condition"
) -> T:
    """Poll `predicate` until it returns something truthy, and return that.

    Never a fixed sleep: the wait between polls is short (0.1 s), and the
    deadline is only reached by a test that already fails. A predicate that
    raises because a container's API does not answer yet is polled again."""
    deadline = time.monotonic() + timeout_s
    last: OSError | http.client.HTTPException | None = None
    while True:
        try:
            value = predicate()
            if value:
                return value
        except (OSError, http.client.HTTPException) as error:
            if isinstance(error, urllib.error.HTTPError):
                # It owns the open answer, and `last` and its traceback keep
                # each other alive: unclosed, it would wait for the collector.
                error.close()
            last = error
        if time.monotonic() > deadline:
            raise AssertionError(f"{what} did not hold within {timeout_s} s") from last
        threading.Event().wait(0.1)


# --- what is in the WAL ---------------------------------------------------------------

type LabelKey = tuple[tuple[str, str], ...]


def key(labels: dict[str, str]) -> LabelKey:
    return tuple(sorted(labels.items()))


def bits(value: float) -> bytes:
    """A float's bytes: equal bit for bit, so NaN == NaN and 0.0 != -0.0."""
    return struct.pack("<d", value)


@dataclass
class WALContents:
    """What a fresh store recovered from the log a test's gregoreo wrote.

    `samples`: per series' stored labels, its (timestamp, value) in LSN order.
    `events`: every recovered event that is not a sample, in LSN order.
    `sample_at`: LSN -> (labels, timestamp, value), for the audit's decisions.
    `audit`: the fresh store's `audit()`.
    `segments`: how many segment files the log has.
    """

    samples: dict[LabelKey, list[tuple[int, float]]]
    events: list[Recorded]
    sample_at: dict[int, tuple[LabelKey, int, float]]
    audit: list[Any]
    segments: int = 1

    def named(self, name: str) -> dict[LabelKey, list[tuple[int, float]]]:
        return {k: v for k, v in self.samples.items() if dict(k)["__name__"] == name}

    def kinds(self) -> Counter[str]:
        """How many of each kind of event, definitions left out."""
        return Counter(
            type(r.event).__name__ for r in self.events if not isinstance(r.event, SeriesDefined)
        )

    def of(self, kind: type) -> list[Any]:
        return [r.event for r in self.events if isinstance(r.event, kind)]


def _contents(entries: Iterator[Recorded], audit: list[Any]) -> WALContents:
    labels: dict[int, LabelKey] = {}
    samples: dict[LabelKey, list[tuple[int, float]]] = {}
    sample_at: dict[int, tuple[LabelKey, int, float]] = {}
    events: list[Recorded] = []
    for entry in entries:
        match entry.event:
            case SampleAppended(series_id, sample):
                series = labels[series_id]
                samples.setdefault(series, []).append((sample.timestamp, sample.value))
                sample_at[entry.lsn] = (series, sample.timestamp, sample.value)
            case SeriesDefined(series_id, defined):
                labels[series_id] = defined.pairs
                events.append(entry)
            case _:
                events.append(entry)
    return WALContents(samples, events, sample_at, audit)


# --- the server under test ------------------------------------------------------------


@dataclass
class LoggedRequest:
    """One request gregoreo answered: what the request-log hook saw."""

    path: str
    query: str
    content_encoding: str | None
    status: int
    body_size: int
    samples: list[tuple[dict[str, str], int, float]] = field(default_factory=list)
    # From the request's own BatchResult, when it reached the store: how
    # many of its samples were already written (a resend), and whether the
    # answer was a 503 dropped by the test after the write.
    duplicates: int = 0
    written: bool = False


class Recorder:
    """The notifier: records what it is given, with one receipt each, so every
    decision delivered is a `Delivery` in the WAL."""

    def __init__(self) -> None:
        self.sent: list[Any] = []

    def notify(self, notification: Notification) -> tuple[Receipt]:
        self.sent.append(notification)
        return (Receipt("it", "test", "recorder"),)


class Down(Notifier):
    """A notifier that is down, for a fresh store opened to read the log back. It
    is never called: nothing is owed, so the start's delivery round sends
    nothing and the store writes nothing. With something owed, that round
    would fail and write a DeliveryFailing (docs/adr/0038)."""

    @override
    def notify(self, notification: Notification) -> tuple[Receipt]:
        raise RuntimeError("down: a store opened to read back delivers nothing")


# A check in every scenario, so the write path always runs one and every log
# starts with a ConfigApplied. It never fires: up_test is always 1.
NEVER = {"type": "threshold", "name": "never", "matcher": {"__name__": "up_test"}, "threshold": 2}


class Gregoreo:
    """gregoreo serving on 0.0.0.0 on a free port, in a thread, on a store the test reads back.

    The store is what `ingest` runs: `open_store` over a `DiskMedium`
    in the test's directory (`data/`, apart from the config, as `--config`
    and `--data` are): segments, the series catalog, a snapshot per
    segment, the hash chain and the audit log, all on real files, fsynced.
    Segments are kept small, so real traffic rolls them. A restart is a new
    `DiskMedium` and store on the same directory, what a new process finds.
    Still in this process, not `python -m gregoreo ingest`, for the hooks
    (the request log and what its handler answers, `answer`, the
    `Recorder` notifier, `fail_stop`); the real process has its own
    end-to-end test. Options were the single file and the memory medium
    side by side (two logs, the reason the single file went), or this one.

    `answer`: a test's override of gregoreo's answer, `(headers, path) ->
    (status, body) or None`, for a request gregoreo would read; the body is
    read first, as gregoreo does. Used to play a receiver that refuses zstd.

    `segment_size`: 2 KiB by default (above). `compact`: run segment
    compaction in the background as `ingest` does (`disk_compactor`: a
    child builds each `.col`, the loop appends and commits it);
    off by default, so the other tests' logs stay plain `.seg` files.
    """

    def __init__(
        self,
        directory: Path,
        host_alias: str,
        *,
        checks: tuple[dict[str, Any], ...] = (),
        scrapers: Mapping[str, Any] | None = None,
        answer: Callable[[Message, str], tuple[int, bytes] | None] | None = None,
        segment_size: int = 2048,
        compact: bool = False,
    ) -> None:
        self.directory = directory
        self.host_alias = host_alias
        self.compact = compact
        # 2 KiB segments by default, so a test's traffic rolls at least one:
        # each segment begins with a snapshot (the scraping leaders, the checks'
        # states) that recovery checks against the replay.
        shard: dict[str, Any] = {"segment_size": segment_size}
        if scrapers is not None:
            shard["scrapers"] = scrapers
        (directory / "shard.json").write_text(json.dumps(shard))
        (directory / "checks").mkdir()
        for check in (NEVER, *checks):
            (directory / "checks" / f"{check['name']}.json").write_text(json.dumps(check))
        self.config: Config = load_config(directory)
        self.data = directory / "data"
        self.data.mkdir()
        self.medium: DiskMedium | None = None  # while serving
        self.notifier = Recorder()
        self.requests: list[LoggedRequest] = []
        self.answer = answer
        self.unavailable_until = 0.0
        self.drop_answers_until = 0.0
        # The BatchResult of the request being served, kept from the store's
        # `append_batch` for the request log's `_reply`: ingest has one thread.
        self.batch_result: BatchResult | None = None
        self.fatal = threading.Event()
        self.port = 0
        self._server: Any = None
        self._thread: threading.Thread | None = None

    @property
    def write_url(self) -> str:
        return f"http://{self.host_alias}:{self.port}{WRITE_PATH}"

    def _open(self, medium: DiskMedium, notifier: Notifier) -> TimeSeriesStore:
        # The config loaded again for each store, as each process would: a
        # check holds its alerts' state, so two stores must never share one.
        return open_store(medium, load_config(self.directory), notifier)

    def unavailable_for(self, seconds: float) -> None:
        """Answer every write 503 for `seconds`, before it reaches the store."""
        self.unavailable_until = time.monotonic() + seconds

    def drop_answers_for(self, seconds: float) -> None:
        """For `seconds`, write every batch, then answer 503: the sender resends
        what gregoreo already has, as after a timeout."""
        self.drop_answers_until = time.monotonic() + seconds

    def start(self) -> None:
        """Serve; on the port of the last run, if there was one (the senders' config names it)."""
        assert self._thread is None, "already serving"
        self._server = None
        # Held until stop(): serve closes the store, the opener the medium.
        self.medium = DiskMedium(self.data, base_of)
        try:
            store = self._open(self.medium, self.notifier)
        except BaseException:
            self.medium.close()
            self.medium = None
            raise
        append_batch = store.append_batch

        def kept(samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
            self.batch_result = append_batch(samples)
            return self.batch_result

        vars(store)["append_batch"] = kept
        started = threading.Event()

        def fail_stop() -> NoReturn:
            self.fatal.set()
            raise SystemExit(70)  # ends this thread alone, and says nothing

        def ready(server: HTTPServer) -> None:
            # Typed a factory; serve passes its handler class, which is subclassed.
            assert isinstance(server.RequestHandlerClass, type)
            server.RequestHandlerClass = _logging(server.RequestHandlerClass, self)
            self._server = server
            started.set()

        self._thread = threading.Thread(
            target=serve,
            args=(store,),
            kwargs={
                "host": "0.0.0.0",  # noqa: S104 (the sender's container reaches it through the host gateway)
                "port": self.port,
                "ready": ready,
                "fail_stop": fail_stop,
                "compactor": disk_compactor(store, self.data) if self.compact else None,
            },
            daemon=True,
        )
        self._thread.start()
        if not started.wait(10):
            # The lock goes with the failed start, so the test's teardown
            # (or a retry) doesn't meet a directory still held.
            self._thread = None
            self._release()
            raise AssertionError("gregoreo did not start")
        self.port = self._server.server_address[1]

    def stop(self) -> None:
        """Stop as on SIGTERM: the request in hand is answered, the store is closed."""
        if self._thread is None:
            self._release()
            return
        try:
            if self._server is not None:  # None: serve never got to listen
                self._server.stop()
            self._thread.join(40)
            assert not self._thread.is_alive(), "serve did not return"
        finally:
            self._thread = None
            self._release()
        assert not self.fatal.is_set(), "gregoreo failed (fail-stop)"

    def _release(self) -> None:
        """Close the medium, if held: whatever happened, the directory's lock goes."""
        if self.medium is not None:
            self.medium.close()
            self.medium = None

    def acked_all(self) -> list[tuple[dict[str, str], int, float]]:
        """Every sample in the requests gregoreo answered 204."""
        return [s for r in list(self.requests) if r.status == 204 for s in r.samples]

    def acked(self, name: str) -> list[tuple[dict[str, str], int, float]]:
        """The samples of metric `name` in the requests gregoreo answered 204."""
        return [
            s
            for r in list(self.requests)
            if r.status == 204
            for s in r.samples
            if s[0].get("__name__") == name
        ]

    def acked_values(self, name: str) -> set[float]:
        return {value for _, _, value in self.acked(name)}

    def read_back(self) -> WALContents:
        """What is actually in the log: stop, then recover it as a new process would.

        The events are read straight from the log (`recover`: every CRC, the
        hash chain, the catalog checked); then a fresh store is opened on it,
        with the same config and a notifier that is down, so recovery as a
        whole must succeed and it writes nothing; its `audit()` is taken.
        The log is read once more after, to prove that open wrote nothing.
        """
        self.stop()
        first = self._events()
        with DiskMedium(self.data, base_of) as medium, self._open(medium, Down()) as store:
            audit = list(store.audit())
            segments = len([n for n in medium.names() if n.startswith("wal/")])
        again = self._events()
        assert again == first, "opening a store to read back wrote to the log"
        contents = _contents(iter(first), audit)
        contents.segments = segments
        return contents

    def _events(self) -> list[Recorded]:
        with DiskMedium(self.data, base_of) as medium:
            # A full read: a local start replays only the hot tail (the newest
            # closed segment and the active one, ADR 0042), so the events of
            # older segments, the config and scrapers' config facts written at
            # the first start among them, would be missing from what the test counts.
            log = LogWriter(
                medium, self.config.segment_size, new_reader=locked_reader(full_read=True)
            )
            try:
                _, entries = log.recover()
                return list(entries)
            finally:
                log.close()


def _logging(Handler: type, gregoreo: Gregoreo) -> type:
    """The request-log hook: gregoreo's own handler, recording each answer.

    A subclass set in `serve`'s `ready` callback, so production code has no
    hook for it. It keeps the body that `_read_body` read, and in `_reply`
    (every answer goes through it, once) records the request with its
    status; a write answered 204 is decoded again here, so a test knows
    exactly which samples gregoreo acknowledged.

    `Handler` is the class `http_ingest.handler` made (the server's
    RequestHandlerClass), named as it is named there: tests/test_code_style.py
    matches bases by simple name, so it sees that `_read_body` and `_reply`
    are overridden here and keeps them methods."""
    # The hooks below override the handler's own methods: if `_read_body` were
    # ever folded away, the override would silently stop running.
    assert "_read_body" in vars(Handler), Handler
    assert "_reply" in vars(Handler), Handler

    class Logged(Handler):  # type: ignore[misc]
        _body: bytes | None = None

        def do_POST(self) -> None:  # http.server's name
            if gregoreo.answer is not None:
                path = self.path.partition("?")[0]
                override = gregoreo.answer(self.headers, path)
                if override is not None:
                    self._body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                    self._reply(*override)
                    return
            super().do_POST()

        def _read_body(self) -> bytes:
            body: bytes = super()._read_body()
            self._body = body
            # An empty body is vmagent's question, not a write.
            if body and time.monotonic() < gregoreo.unavailable_until:
                raise Refused(503, "unavailable, held by a test")
            return body

        def _reply(self, status: int, body: bytes, headers: Iterable[tuple[str, str]] = ()) -> None:
            path, _, query = self.path.partition("?")
            encoding = self.headers.get("Content-Encoding")
            result, gregoreo.batch_result = gregoreo.batch_result, None
            if result is not None and time.monotonic() < gregoreo.drop_answers_until:
                status, body = 503, b"written, but the answer is dropped by a test\n"
            logged = LoggedRequest(path, query, encoding, status, len(self._body or b""))
            if result is not None:
                logged.written, logged.duplicates = True, len(result.duplicates)
            if path == WRITE_PATH and status == 204 and self._body:
                # Decoded once already, by gregoreo, or it would not be a 204.
                logged.samples, _ = decode_write_request(self.headers, self._body)
            gregoreo.requests.append(logged)
            super()._reply(status, body, headers)

    return Logged


@pytest.fixture
def gregoreo_server(tmp_path: Path, host_alias: str) -> Iterator[Callable[..., Gregoreo]]:
    """`gregoreo_server(**options) -> Gregoreo`, started; see `Gregoreo` for the options."""
    made: list[Gregoreo] = []

    def make(**options: Any) -> Gregoreo:
        directory = tmp_path / f"gregoreo{len(made)}"
        directory.mkdir()
        server = Gregoreo(directory, host_alias, **options)
        made.append(server)
        server.start()
        return server

    yield make
    for server in made:
        server.stop()


@pytest.fixture
def metrics_target() -> Iterator[MetricsTarget]:
    target = MetricsTarget()
    yield target
    target.close()


# --- the senders ----------------------------------------------------------------------


class Sender:
    """A started container, and its own HTTP API as seen from the test."""

    def __init__(self, container: DockerContainer, port: int) -> None:
        self.container = container
        self.stopped = False
        self.api = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(port)}"

    def get(self, path: str, **params: str) -> bytes:
        url = self.api + path + ("?" + urllib.parse.urlencode(params) if params else "")
        with urllib.request.urlopen(url, timeout=5) as response:
            body: bytes = response.read()
            return body

    def metric(self, name: str, **labels: str) -> float:
        """The sum of a metric of the sender's own, from its `/metrics`."""
        total = 0.0
        for line in self.get("/metrics").decode().splitlines():
            if line.startswith("#") or not line.startswith(name):
                continue
            head, _, value = line.rpartition(" ")
            series, _, rest = head.partition("{")
            if series != name or not all(f'{k}="{v}"' in rest for k, v in labels.items()):
                continue
            total += float(value)
        return total

    def stop(self) -> None:
        """Remove the container; again is a no-op (a test may stop one before teardown)."""
        if not self.stopped:
            self.stopped = True
            self.container.stop()

    def logs(self) -> str:
        out, err = self.container.get_logs()
        return (out + err).decode(errors="replace")


@dataclass
class Exporter:
    """A scrape target in a container: its container, and its port as the host sees it."""

    sender: Sender
    port: int


@pytest.fixture
def node_exporter(senders: list[Sender]) -> Exporter:
    """node_exporter, started and answering `/metrics`; scraped through the host's port."""
    sender = _start(NODE_EXPORTER_IMAGE, 9100, {}, None)
    senders.append(sender)
    eventually(lambda: sender.get("/metrics"), what="node_exporter ready")
    return Exporter(sender, int(sender.container.get_exposed_port(9100)))


def prometheus_config(
    target: MetricsTarget | Exporter,
    gregoreo: Gregoreo,
    *,
    external_labels: dict[str, str] | None = None,
    protobuf_message: str | None = None,
) -> str:
    """A prometheus.yml (as JSON, which YAML reads): one scrape job, one remote write.

    Fast settings: a scrape a second, a batch sent within a second, and a
    retry after 100 ms backing off to at most 1 s, so a test sees in seconds
    what defaults would take minutes to show."""
    host = gregoreo.host_alias
    remote: dict[str, Any] = {
        "url": gregoreo.write_url,
        "queue_config": {
            "batch_send_deadline": "1s",
            "min_backoff": "100ms",
            "max_backoff": "1s",
        },
    }
    if protobuf_message is not None:
        remote["protobuf_message"] = protobuf_message
    config: dict[str, Any] = {
        "global": {"scrape_interval": "1s", "scrape_timeout": "1s"},
        "scrape_configs": [
            {"job_name": JOB, "static_configs": [{"targets": [f"{host}:{target.port}"]}]}
        ],
        "remote_write": [remote],
    }
    if external_labels:
        config["global"]["external_labels"] = external_labels
    return json.dumps(config, indent=2)


def _scrape_config(target: MetricsTarget, host: str) -> str:
    return json.dumps(
        {
            "global": {"scrape_interval": "1s", "scrape_timeout": "1s"},
            "scrape_configs": [
                {"job_name": JOB, "static_configs": [{"targets": [f"{host}:{target.port}"]}]}
            ],
        }
    )


@pytest.fixture
def senders() -> Iterator[list[Sender]]:
    made: list[Sender] = []
    yield made
    for sender in made:
        if sender.stopped:
            continue
        # Shown by pytest only for a failed test: what the sender said about it.
        print(f"--- {sender.container.image} logs ---\n{sender.logs()[-4000:]}")
        sender.stop()


def _start(image: str, port: int, files: dict[str, str], command: list[str] | None) -> Sender:
    _, extra_hosts = _host_address()
    container = DockerContainer(image).with_exposed_ports(port)
    if extra_hosts:
        container = container.with_kwargs(extra_hosts=extra_hosts)
    if command is not None:
        container = container.with_command(command)
    for path, content in files.items():
        container = container.with_copy_into_container(content.encode(), path)
    container.start()
    return Sender(container, port)


@pytest.fixture
def prometheus(senders: list[Sender]) -> Callable[[str], Sender]:
    """`prometheus(config) -> Sender`, ready (its `/-/ready` answers 200)."""

    def start(config: str) -> Sender:
        sender = _start(PROMETHEUS_IMAGE, 9090, {"/etc/prometheus/prometheus.yml": config}, None)
        senders.append(sender)
        eventually(lambda: sender.get("/-/ready"), what="Prometheus ready")
        return sender

    return start


@pytest.fixture
def vmagent(senders: list[Sender], host_alias: str) -> Callable[..., Sender]:
    """`vmagent(target, gregoreo, *args, image=VMAGENT_IMAGE) -> Sender`, ready."""

    def start(
        target: MetricsTarget, gregoreo: Gregoreo, *args: str, image: str = VMAGENT_IMAGE
    ) -> Sender:
        command = [
            "-promscrape.config=/scrape.yml",
            f"-remoteWrite.url={gregoreo.write_url}",
            "-remoteWrite.flushInterval=1s",
            "-remoteWrite.retryMinInterval=100ms",
            "-remoteWrite.tmpDataPath=/tmp/vmagent",
            *args,
        ]
        if image == VMAGENT_IMAGE:
            # Newer than the probing image, which refuses it as unknown.
            command.append("-remoteWrite.retryMaxInterval=1s")
        files = {"/scrape.yml": _scrape_config(target, host_alias)}
        sender = _start(image, 8429, files, command)
        senders.append(sender)
        eventually(lambda: sender.get("/health"), what="vmagent ready")
        return sender

    return start


def prometheus_raw_samples(
    sender: Sender, selector: str, window: str, extra_labels: dict[str, str] | None = None
) -> dict[LabelKey, list[tuple[int, float]]]:
    """Prometheus' own copy of what it scraped: `selector[window]`, raw samples.

    A range vector in an instant query returns the samples as stored, with
    their exact timestamps (ms) and values (Go's shortest round-trip text, so
    `float()` gives the same bits back). Prometheus wrote these to its TSDB
    and sent them to gregoreo, so it is the oracle for gregoreo's WAL.
    `extra_labels`: what remote write adds, its external labels (minus the
    replica label, which gregoreo strips); its TSDB does not store them."""
    body = json.loads(sender.get("/api/v1/query", query=f"{selector}[{window}]"))
    assert body["status"] == "success", body
    out: dict[LabelKey, list[tuple[int, float]]] = {}
    for series in body["data"]["result"]:
        labels = {**series["metric"], **(extra_labels or {})}
        out[key(labels)] = [(round(float(t) * 1000), float(v)) for t, v in series["values"]]
    return out


# --- assertions shared by the tests ----------------------------------------------------


def assert_wal_equals_prometheus(
    contents: WALContents, oracle: dict[LabelKey, list[tuple[int, float]]]
) -> int:
    """gregoreo's samples equal Prometheus' own, exactly, over the steady window.

    The window is (start, cut]: `start` is the first scrape of the series
    that started last (a first scrape may sit outside what both saw), `cut`
    the newest sample gregoreo has of the series it has least of (one sent
    by another shard may still have been queued when gregoreo stopped).
    `cut` comes from gregoreo's own output, so the tail past it is checked
    apart, against what gregoreo acknowledged (`assert_acked_are_in_the_wal`),
    and the head by the counter starting at 1.
    Inside it: the same series, the same timestamps, the values bit for bit,
    nothing missing, extra or twice. Returns how many scrapes it spans."""
    assert set(contents.samples) == set(oracle), (
        f"series differ: only in gregoreo {set(contents.samples) - set(oracle)}, "
        f"only in Prometheus {set(oracle) - set(contents.samples)}"
    )
    start = max(samples[0][0] for samples in oracle.values())
    cut = min(samples[-1][0] for samples in contents.samples.values())
    for series, theirs in oracle.items():
        ours = [(t, bits(v)) for t, v in contents.samples[series] if start < t <= cut]
        expected = [(t, bits(v)) for t, v in theirs if start < t <= cut]
        assert ours == expected, f"{dict(series)['__name__']}: WAL differs from Prometheus"
    return len([t for t, _ in oracle[next(iter(oracle))] if start < t <= cut])


def assert_counter_has_no_gap_and_no_repeat(
    contents: WALContents, name: str, first: int | None = 1
) -> list[float]:
    """The counter's values in the WAL: consecutive integers, at strictly increasing
    times, from `first` (the target's first scrape is 1), so a loss at the head
    shows too. `first=None` for a stream that may start later (a scraping
    cluster's)."""
    [(series, samples)] = contents.named(name).items()
    times = [t for t, _ in samples]
    values = [v for _, v in samples]
    assert values, f"no {name} in the WAL"
    if first is not None:
        assert values[0] == first, f"{series}: starts at {values[0]}, not {first}"
    assert values == [float(v) for v in range(int(values[0]), int(values[0]) + len(values))], (
        f"{series}: not consecutive: {values}"
    )
    assert all(a < b for a, b in itertools.pairwise(times)), "times not increasing"
    return values


def assert_acked_are_in_the_wal(
    gregoreo: Gregoreo,
    contents: WALContents,
    keep: Callable[[dict[str, str], int], bool] = lambda _labels, _timestamp: True,
) -> int:
    """Every sample gregoreo answered 204 is in the log: a 204 promises it is durable.

    Labels as stored: the replica label is stripped (ADR 0034). `keep` picks
    the samples to check (those of a replica that isn't the leader are answered 204 and
    dropped by design). Checks the tail the oracle windows leave out: a sample acked
    just before a stop. Returns how many were checked."""
    stored = {s: {(t, bits(v)) for t, v in samples} for s, samples in contents.samples.items()}
    checked = 0
    for labels, timestamp, value in gregoreo.acked_all():
        if not keep(labels, timestamp):
            continue
        series = key({k: v for k, v in labels.items() if k != "__replica__"})
        assert (timestamp, bits(value)) in stored.get(series, set()), (
            f"acked but not in the WAL: {dict(series)} @ {timestamp} = {value}"
        )
        checked += 1
    return checked


def assert_one_definition_per_series(contents: WALContents) -> None:
    defined = [r.event.labels.pairs for r in contents.events if isinstance(r.event, SeriesDefined)]
    assert len(defined) == len(set(defined)), "a series defined twice"
    assert set(defined) >= set(contents.samples), "a sample of a series never defined"


def assert_events(contents: WALContents, expected: dict[str, int]) -> None:
    """The non-sample events are exactly `expected` (definitions checked apart)."""
    assert_one_definition_per_series(contents)
    assert contents.kinds() == Counter(expected), contents.kinds()


_FACTS = {
    ConfigApplied: (ConfigEntry, "config"),
    Delivered: (DeliveredEntry, "delivered"),
    ScrapingLeaderChanged: (ScrapingLeaderEntry, "change"),
    ScrapersConfigApplied: (ScrapersConfigEntry, "applied"),
    CheckQuarantined: (CheckQuarantinedEntry, "fact"),
    DeliveryFailing: (DeliveryFailingEntry, "fact"),
    DeliveryRestored: (DeliveryRestoredEntry, "fact"),
}


def assert_audit_agrees_with_the_wal(contents: WALContents) -> None:
    """ADR 0031: every non-sample event in the WAL is in the audit at its LSN, and
    every audited fact and decision has its source in the WAL at the same LSN.

    Facts are compared whole, in order. A decision's source is a sample: the
    WAL holds, at the decision's LSN, a sample of the series and value the
    audit names. A scraping leader change's cause is the WAL's sample right
    after it (its record holds the change, the sample's definition if any, then the
    sample): the labels as stored, the value by bits, the time `change.at`.
    And every decision delivered (a Delivery in the WAL) is an audited
    decision of the same check, LSN and state.

    A sample's decisions are in the WAL too (docs/adr/0049): each
    SeriesPhaseChanged and AlertChanged at an LSN of its own, its sample's
    LSN as its `cause`. The audit holds each at that sample's LSN, its
    SOURCE_LSN, as a PhaseEntry or a TransitionEntry: so they are compared
    as decisions, in log order, not as facts at the same LSN."""
    wal_facts = [
        (r.lsn, r.event)
        for r in contents.events
        if not isinstance(r.event, SeriesDefined | SeriesPhaseChanged | AlertChanged)
    ]
    audited_facts: list[tuple[int, Any]] = []
    decisions: list[TransitionEntry] = []
    phases: list[PhaseEntry] = []
    for entry in contents.audit:
        if isinstance(entry, TransitionEntry):
            decisions.append(entry)
            continue
        if isinstance(entry, PhaseEntry):
            phases.append(entry)
            continue
        kind = next(e for e, (a, _) in _FACTS.items() if isinstance(entry, a))
        audited_facts.append((entry.lsn, getattr(entry, _FACTS[kind][1])))
    assert audited_facts == wal_facts
    for change in (e for e in contents.audit if isinstance(e, ScrapingLeaderEntry)):
        series, timestamp, value = contents.sample_at[
            min(lsn for lsn in contents.sample_at if lsn > change.lsn)
        ]
        assert change.sample.labels.pairs == series
        assert bits(change.sample.value) == bits(value)
        assert change.change.at == timestamp
    recorded_edges = [
        (r.cause, e.check, e.version, e.from_phase, e.to_phase)
        for r in contents.events
        if isinstance(e := r.event, SeriesPhaseChanged)
    ]
    assert recorded_edges == [(p.lsn, p.check, p.version, p.from_phase, p.to_phase) for p in phases]
    recorded_alerts = [
        (r.cause, e.check, e.version, e.group, e.from_state, e.to_state)
        for r in contents.events
        if isinstance(e := r.event, AlertChanged)
    ]
    assert recorded_alerts == [
        (d.lsn, d.check, d.version, d.group, d.from_state, d.to_state) for d in decisions
    ]
    both: list[PhaseEntry | TransitionEntry] = [*phases, *decisions]
    for decision in both:
        assert decision.cause is Cause.SAMPLE  # no config announced and nothing dropped here
        series, timestamp, value = contents.sample_at[decision.lsn]
        assert decision.sample is not None
        assert decision.sample.labels.pairs == series
        assert bits(decision.sample.value) == bits(value)
        assert decision.timestamp == timestamp
    delivered = {
        (d.check, d.lsn, d.state)
        for r in contents.events
        if isinstance(r.event, Delivered)
        for d in r.event.deliveries
    }
    assert delivered == {(d.check, d.lsn, d.to_state) for d in decisions}
