"""Records a real Prometheus' remote write into a corpus (bench/corpus.py).

`python -m bench corpus collect --interval 15 --duration 17h --out FILE` starts
node_exporter and Prometheus in containers, lets Prometheus scrape the first
and remote-write to a recorder in this process, and keeps what arrived as a
corpus: the real samples, bit for bit, that the codec comparison replays into
gregoreo and into VictoriaMetrics
(docs/adr/0041-codec-corpus.md).

Why record the remote write and not read Prometheus' TSDB or query it back:
the remote write is what both systems under test receive in production, so
the corpus is the input as it arrives, including the stale markers and the
scrape timestamps (Prometheus stamps a sample with the scrape's start, not
with the arrival). Querying back would round values through JSON and lose
NaN payloads; reading the TSDB needs Prometheus' block format.

Why the corpus keeps no request boundaries: the comparison measures codec
size on the series, and a replay re-batches as it likes. What the recorder
must get right is the set of samples: each (series, timestamp) once, with the
bits it arrived with.

Remote write 1.0 and snappy only. Prometheus can send 2.0 (another message)
or zstd on request; neither is configured here, and a body that is not what
the decoder expects is refused rather than guessed at, because a half-decoded
corpus would make the comparison quietly wrong.
"""

import os
import threading
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import pairwise
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol, override

import cramjam
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.message import DecodeError

from bench.corpus import Corpus, CorpusError, CorpusSeries, write_corpus

if TYPE_CHECKING:  # imported where a container starts: only that needs testcontainers
    from testcontainers.core.container import DockerContainer

from bench.images import NODE_EXPORTER_IMAGE, PROMETHEUS_IMAGE, VICTORIA_METRICS_IMAGE

_F = descriptor_pb2.FieldDescriptorProto


def _build_request_class() -> Any:
    # Any: protobuf makes the class at run time, so its fields have no static type.
    """The official protobuf class of a WriteRequest, to decode with.

    Built the way bench/remote_write_client.py builds its encoder, in a pool
    of its own, but not shared with it: the decoder must not be the
    encoder's mirror image, or a field number wrong in both would go
    unnoticed. Only what the recorder reads is declared: protobuf keeps the
    rest (exemplars, histograms, metadata) as unknown fields and skips it.
    """
    proto = descriptor_pb2.FileDescriptorProto(
        name="corpus_collect.proto", package="corpuscollect", syntax="proto3"
    )

    def message(name: str, *fields: tuple[str, int, int, str | None, bool]) -> None:
        msg = proto.message_type.add(name=name)
        for field_name, number, type_, type_name, repeated in fields:
            field = msg.field.add(
                name=field_name,
                number=number,
                type=type_,
                label=_F.LABEL_REPEATED if repeated else _F.LABEL_OPTIONAL,
            )
            if type_name:
                field.type_name = type_name

    message(
        "Label", ("name", 1, _F.TYPE_STRING, None, False), ("value", 2, _F.TYPE_STRING, None, False)
    )
    message(
        "Sample",
        # fixed64 and not double: same wire type (8 little-endian bytes), but
        # the decoder then hands over the raw bits. As a double the value would
        # take a trip through a float register, which some FPU paths use to quiet
        # a signalling NaN; the stale marker is one (0x7FF0000000000002).
        ("value", 1, _F.TYPE_FIXED64, None, False),
        ("timestamp", 2, _F.TYPE_INT64, None, False),
    )
    message(
        "TimeSeries",
        ("labels", 1, _F.TYPE_MESSAGE, ".corpuscollect.Label", True),
        ("samples", 2, _F.TYPE_MESSAGE, ".corpuscollect.Sample", True),
    )
    message("WriteRequest", ("timeseries", 1, _F.TYPE_MESSAGE, ".corpuscollect.TimeSeries", True))
    pool = descriptor_pool.DescriptorPool()
    pool.Add(proto)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName("corpuscollect.WriteRequest"))


_WRITE_REQUEST = _build_request_class()

Labels = tuple[tuple[str, str], ...]


def series_key(labels: Labels) -> str:
    """A series as a selector, `{__name__="up",job="t"}`: what `meta` names a gap by.

    No escaping: it is a name for a human to read in a report, and it is a
    JSON string whatever the label text holds (the writer escapes it).
    """
    return "{" + ",".join(f'{name}="{value}"' for name, value in labels) + "}"


class Recording:
    """The samples of a stream of remote write requests, each (series, timestamp) once.

    Why a dict per series and not an append-only list: Prometheus' queue
    shards a series to one shard, so one series arrives in order, but a retry
    after a timeout resends an old batch after newer ones. A resend of what
    is already here is a duplicate (counted, dropped); the same timestamp
    with different bits is a conflict, which no replay could be right about,
    so it is refused (CorpusError) and the request is not applied at all.
    Options for the conflict: keep the first, keep the last, or refuse. Refusing:
    the corpus is evidence, and a silent choice would be an unreviewed edit of it.
    """

    def __init__(self, interval_s: int) -> None:
        self.interval_s = interval_s
        self.duplicates = 0
        # What the recorder refused (400) or failed on (500), for `collect` to fail on: Prometheus
        # does not retry a 4xx, so the samples of a refused request are lost for good.
        self.refused: list[str] = []
        self._samples: dict[Labels, dict[int, int]] = {}
        self._lock = threading.Lock()

    def add(self, body: bytes, headers: Mapping[str, str]) -> None:
        """Decode one snappy remote write 1.0 body and keep its samples."""
        lowered = {name.lower(): value for name, value in headers.items()}
        if lowered.get("content-encoding", "").lower() != "snappy" or "write.v2" in lowered.get(
            "content-type", ""
        ):
            raise CorpusError("only remote write 1.0 with snappy is recorded")
        try:
            raw = bytes(cramjam.snappy.decompress_raw(body))
        except cramjam.DecompressionError as error:
            raise CorpusError(f"the body is not snappy: {error}") from error
        request = _WRITE_REQUEST()
        try:
            request.ParseFromString(raw)
        except DecodeError as error:
            raise CorpusError(f"the body is not a WriteRequest: {error}") from error

        # Stage the whole request first so that a conflict leaves nothing applied.
        staged: dict[Labels, dict[int, int]] = {}
        duplicates = 0
        for item in request.timeseries:
            labels = tuple(sorted((label.name, label.value) for label in item.labels))
            names = [name for name, _ in labels]
            if len(set(names)) != len(names):
                raise CorpusError(f"a label name repeats in {series_key(labels)}")
            if not item.samples:
                continue  # a native-histogram-only series: nothing this corpus keeps
            mine = staged.setdefault(labels, {})
            for sample in item.samples:
                bits = sample.value
                if sample.timestamp not in mine:
                    mine[sample.timestamp] = bits
                elif mine[sample.timestamp] == bits:
                    duplicates += 1
                else:
                    raise CorpusError(f"conflict at {sample.timestamp} in {series_key(labels)}")
        with self._lock:
            for labels, samples in staged.items():
                kept = self._samples.get(labels, {})
                for timestamp, bits in samples.items():
                    if timestamp in kept and kept[timestamp] != bits:
                        raise CorpusError(f"conflict at {timestamp} in {series_key(labels)}")
            for labels, samples in staged.items():
                kept = self._samples.setdefault(labels, {})
                for timestamp, bits in samples.items():
                    if timestamp in kept:
                        duplicates += 1
                    kept[timestamp] = bits
            self.duplicates += duplicates

    @property
    def gaps(self) -> list[tuple[str, int, int]]:
        """(series key, from ms, to ms) where a step is over 2 x the interval."""
        limit = 2 * self.interval_s * 1000
        found: list[tuple[str, int, int]] = []
        with self._lock:
            for labels in sorted(self._samples):
                times = sorted(self._samples[labels])
                found.extend(
                    (series_key(labels), a, b) for a, b in pairwise(times) if b - a > limit
                )
        return found

    def ragged_edges(self) -> list[tuple[str, str, int]]:
        """(series key, "starts late" or "ends early", ms) for series that do not span the run.

        `gaps` only sees holes between two recorded samples; a node_exporter
        that died, or a target that appeared late, leaves a series that
        starts after or ends before the others, with no step to measure.
        The run spans the earliest to the latest sample of any series; a
        series whose first sample is more than 2 x the interval after the
        start, or whose last is more than 2 x the interval before the end,
        is listed with the distance. A series that ends in a stale marker is
        listed too: a stale marker is a legitimate end for one series, but
        for a whole run it is what a dead exporter looks like, and which of
        the two it was is for the reader of the report to judge.
        """
        limit = 2 * self.interval_s * 1000
        with self._lock:
            if not self._samples:
                return []
            firsts = {labels: min(times) for labels, times in self._samples.items()}
            lasts = {labels: max(times) for labels, times in self._samples.items()}
        start, end = min(firsts.values()), max(lasts.values())
        found: list[tuple[str, str, int]] = []
        for labels in sorted(firsts):
            if firsts[labels] - start > limit:
                found.append((series_key(labels), "starts late", firsts[labels] - start))
            if end - lasts[labels] > limit:
                found.append((series_key(labels), "ends early", end - lasts[labels]))
        return found

    def corpus(self, meta: dict[str, object]) -> Corpus:
        with self._lock:
            ordered = []
            for labels in sorted(self._samples):
                samples = sorted(self._samples[labels].items())
                ordered.append(
                    CorpusSeries(labels, tuple(t for t, _ in samples), tuple(b for _, b in samples))
                )
        return Corpus(dict(meta), tuple(ordered))


def serve_recorder(recording: Recording, port: int = 0) -> tuple[ThreadingHTTPServer, int]:
    """Serve `recording` on 0.0.0.0 (a container reaches the host, not 127.0.0.1); (server, port).

    Answers 204 when a request is recorded and 400 when it is refused (the
    refusal is kept in `recording.refused`). The caller shuts the server down.

    The exposure, accepted: for the length of a collection (hours), an
    unauthenticated HTTP endpoint listens on every interface, on an
    ephemeral port. Anyone who can reach this machine on that port can POST
    a remote-write body into the recording. Options for the bind address:
    - 127.0.0.1: enough for Docker Desktop and Podman on macOS, whose
      proxies connect to the host's loopback, but not for Docker on Linux,
      where a container reaches the bridge's gateway address, not loopback;
    - the address the container reaches, asked of the runtime: right on
      each runtime, but each says it differently (a bridge gateway on
      Linux, a proxy on the VMs), so it is a probe per runtime to write and
      keep working, for a tool run a few times a year;
    - 0.0.0.0 (this): works on every runtime. What a stray POST can do is
      bounded: a body that is not remote write is refused and aborts the
      run, and one that is adds samples that show up in the corpus' counts
      (a series too many, or `duplicates`), which are checked before a
      corpus is committed. Collect on a trusted network or behind a host
      firewall (bench/corpus/README.md says so).
    """

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"  # Prometheus keeps its connection

        def do_POST(self) -> None:
            try:
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                recording.add(body, dict(self.headers.items()))
                status = 204
            except CorpusError as error:
                recording.refused.append(str(error))
                status = 400
            except Exception as error:  # noqa: BLE001 (recorded, and `collect` aborts)
                # Anything else (a bad Content-Length, a decoder fault) would kill
                # this thread, and Prometheus would retry the same batch for ever
                # while `collect` saw nothing. 500 is retried by Prometheus, so the
                # failure is also recorded, and `collect` aborts on it. The body may
                # be half read: the connection is not reused.
                recording.refused.append(f"{type(error).__name__}: {error}")
                self.close_connection = True
                status = 500
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        @override
        def log_message(self, format: str, *args: object) -> None:
            pass  # a 17 hour run would log a line every second

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)  # noqa: S104 (the scraping container reaches it through the host gateway)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, server.server_address[1]


def parse_duration(text: str) -> float:
    """Seconds from `90s`, `3m`, `17h` (a number, fractions allowed, and one suffix)."""
    units = {"s": 1, "m": 60, "h": 3600}
    number, unit = text[:-1], text[-1:]
    try:
        seconds = float(number) * units[unit]
        if not number.replace(".", "", 1).isdigit() or not 0 < seconds < float("inf"):
            raise ValueError
    except KeyError, ValueError:
        raise ValueError(
            f"duration {text!r}: want a positive number and s, m or h (90s, 3m, 17h)"
        ) from None
    return seconds


# --- the containers (only `collect` gets here; the rest above needs none) ---------------


def _host_address() -> tuple[str, dict[str, str]]:
    """(the name containers reach this host by, the extra_hosts that makes it resolve).

    Copied from tests/containers/conftest.py (bench/ never imports tests/).
    Options: `host.docker.internal` with `host-gateway` (Docker; Podman 5 on a
    Mac refuses it), `host.containers.internal` (Podman's own name, in every
    container with no flag), or the bridge gateway's IP (Linux only). The
    runtime decides, as it reports itself. `GREGOREO_IT_HOST` overrides the
    name, as in the tests.
    """
    import os

    import docker

    override = os.environ.get("GREGOREO_IT_HOST")
    if override:
        return override, {}
    client = docker.from_env()
    try:
        components = client.version().get("Components", [])
    finally:
        client.close()
    if "podman" in " ".join(str(c.get("Name", "")) for c in components).lower():
        return "host.containers.internal", {}
    return "host.docker.internal", {"host.docker.internal": "host-gateway"}


def _wait(url: str, what: str, deadline_s: float = 60.0) -> None:
    import urllib.error
    import urllib.request

    end = time.monotonic() + deadline_s
    while True:
        try:
            with urllib.request.urlopen(url, timeout=3):
                return
        except OSError as error:
            if isinstance(error, urllib.error.HTTPError):
                # A 503 while it starts: the error owns the open answer.
                error.close()
            if time.monotonic() > end:
                raise TimeoutError(f"{what} not ready after {deadline_s}s") from None
            time.sleep(0.5)


class Started(Protocol):
    """A started container, as `collect` uses it."""

    def mapped_port(self, exposed: int) -> int: ...
    def wait_ready(self, exposed: int, path: str, what: str) -> None: ...
    def status(self) -> str: ...
    def stop_gracefully(self, timeout_s: int) -> int: ...
    def remove(self) -> None: ...


class Runtime(Protocol):
    """The seam's contract: the members `collect` uses (PodmanOrDockerRuntime, or a fake)."""

    def host(self) -> str: ...
    def start(self, image: str, exposed: int, files: dict[str, bytes]) -> Started: ...


class PodmanOrDockerRuntime:
    """The seam `collect` starts containers through: the real one, on testcontainers.

    Why a seam and not testcontainers called inline: what `collect` must
    refuse (an exporter that died, a Prometheus killed on stop, a refusal
    mid-run) cannot be made to happen in a real container on demand, and a
    refusal path with no test is a finding. The tests give `collect` a fake
    runtime with the same four members; only this class needs a container
    runtime, and the `-m containers` test covers it. Options: patching
    testcontainers' classes (couples the tests to its internals) or this
    small seam (a few lines, and the contract is written down).
    """

    def __init__(self) -> None:
        self._extra_hosts: dict[str, str] = {}

    def host(self) -> str:
        """The name containers reach this machine by."""
        name, self._extra_hosts = _host_address()
        return name

    def start(
        self, image: str, exposed: int, files: dict[str, bytes], command: str | None = None
    ) -> _Container:
        """Start `image`; `command` (the flags, as one string) is for a caller that needs any.

        `collect` passes none (its fakes do not take one); the codec
        comparison starts VictoriaMetrics with its retention flag.
        """
        from testcontainers.core.container import DockerContainer

        container = DockerContainer(image, command=command).with_exposed_ports(exposed)
        if self._extra_hosts:
            container = container.with_kwargs(extra_hosts=self._extra_hosts)
        for path, content in files.items():
            container = container.with_copy_into_container(content, path)
        container.start()
        return _Container(container)


class _Container:
    """One started container; the members `collect` uses (a fake has the same)."""

    def __init__(self, container: DockerContainer) -> None:
        self._container = container

    def mapped_port(self, exposed: int) -> int:
        return int(self._container.get_exposed_port(exposed))

    def url(self, exposed: int) -> str:
        """The base URL this machine reaches the container's `exposed` port by."""
        return f"http://{self._container.get_container_host_ip()}:{self.mapped_port(exposed)}"

    def wait_ready(self, exposed: int, path: str, what: str) -> None:
        ip = self._container.get_container_host_ip()
        _wait(f"http://{ip}:{self.mapped_port(exposed)}{path}", what)

    def status(self) -> str:
        wrapped = self._container.get_wrapped_container()
        wrapped.reload()
        status: str = wrapped.status
        return status

    def stop_gracefully(self, timeout_s: int) -> int:
        """SIGTERM, then SIGKILL after `timeout_s`; the exit code (137 if it was killed).

        testcontainers' own `stop()` removes with force at once, so no queue
        would flush; the wrapped container is stopped by hand.
        """
        wrapped = self._container.get_wrapped_container()
        wrapped.stop(timeout=timeout_s)
        wrapped.reload()
        code: int = wrapped.attrs["State"]["ExitCode"]
        return code

    def remove(self) -> None:
        self._container.stop()


def _prometheus_config(interval_s: int, scrape_target: str, write_url: str) -> str:
    import json

    # A scrape timeout can't exceed the interval; 10 s is Prometheus' own default.
    timeout = min(interval_s, 10)
    return json.dumps(
        {
            "global": {"scrape_interval": f"{interval_s}s", "scrape_timeout": f"{timeout}s"},
            "scrape_configs": [
                {"job_name": "node", "static_configs": [{"targets": [scrape_target]}]}
            ],
            # Defaults of the queue except the deadline: a batch is sent within a
            # second, so a stopped Prometheus has little left to flush.
            "remote_write": [{"url": write_url, "queue_config": {"batch_send_deadline": "1s"}}],
        }
    )


def write_corpus_atomically(out: Path, corpus: Corpus) -> None:
    """Write beside `out` and rename into place, so a failed write never touches `out`.

    A re-run over an existing file would otherwise truncate it first, and a
    17 hour corpus is the one thing that cannot be re-made. Rename is atomic
    on one filesystem, hence the temporary name in the same directory.
    """
    part = out.with_name(out.name + ".part")
    try:
        write_corpus(part, corpus)
        os.replace(part, out)
    finally:
        part.unlink(missing_ok=True)


def collect(
    out: Path,
    interval_s: int,
    duration_s: float,
    *,
    runtime: Runtime | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Corpus:
    """Record `duration_s` seconds of node_exporter, scraped every `interval_s`, into `out`.

    Prometheus is stopped first (SIGTERM, up to a minute): on shutdown its
    remote write queue flushes what it still holds, and the recorder must
    still be listening then. Nothing is written to `out` unless the whole
    run held: an exporter that died, a refused request or a Prometheus that
    was killed on stop raises, and the corpus is not written.

    `runtime`, `sleep` and `clock` are seams for the tests (see
    `PodmanOrDockerRuntime`): a fake runtime, and a clock that needs no
    real 17 hours.
    """
    runtime = runtime or PodmanOrDockerRuntime()
    collected_at = datetime.now(UTC).isoformat(timespec="seconds")
    host = runtime.host()
    recording = Recording(interval_s)
    server, port = serve_recorder(recording)
    exporter = prometheus = None
    try:
        exporter = runtime.start(NODE_EXPORTER_IMAGE, 9100, {})
        exporter.wait_ready(9100, "/metrics", "node_exporter")
        config = _prometheus_config(
            interval_s, f"{host}:{exporter.mapped_port(9100)}", f"http://{host}:{port}/"
        )
        prometheus = runtime.start(
            PROMETHEUS_IMAGE, 9090, {"/etc/prometheus/prometheus.yml": config.encode()}
        )
        prometheus.wait_ready(9090, "/-/ready", "Prometheus")
        end = clock() + duration_s
        while (left := end - clock()) > 0:
            sleep(min(left, 30.0))
            # A refusal is a batch Prometheus will never resend: the run is already
            # unsalvageable, so stop now and not after 17 hours.
            if recording.refused:
                raise CorpusError(f"recorder refused requests: {recording.refused[:3]}")
            # The exporter too: when it dies Prometheus records `up` 0 and stale
            # markers and carries on, and nothing in the samples says the run is useless.
            for name, container in (("Prometheus", prometheus), ("node_exporter", exporter)):
                if (status := container.status()) != "running":
                    raise RuntimeError(f"{name} stopped on its own ({status})")
        # `stop` returns normally after SIGKILL too (the 60 s ran out before the
        # queue flushed): 137 means the tail of every series may be missing.
        code = prometheus.stop_gracefully(60)
        if code != 0:
            raise RuntimeError(
                f"Prometheus exited with {code} on stop: its queue may not be flushed"
            )
    finally:
        for started in (prometheus, exporter):
            if started is not None:
                started.remove()
        server.shutdown()
        server.server_close()
    if recording.refused:
        raise CorpusError(
            f"{len(recording.refused)} requests were refused: {recording.refused[:3]}"
        )
    corpus = recording.corpus(
        {
            "interval_s": interval_s,
            "collected_at": collected_at,
            "prometheus_image": PROMETHEUS_IMAGE,
            "node_exporter_image": NODE_EXPORTER_IMAGE,
            "victoria_metrics_image": VICTORIA_METRICS_IMAGE,
            "duration_s": duration_s,
            "duplicates": recording.duplicates,
            "gaps": [list(gap) for gap in recording.gaps],
            "ragged_edges": [list(edge) for edge in recording.ragged_edges()],
        }
    )
    write_corpus_atomically(out, corpus)
    return corpus
