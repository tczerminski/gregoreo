"""Ingestion over HTTP: Prometheus' text format and remote write, one request at a time.

Two ways in, one way to the store:

- `POST /api/v1/import/prometheus` takes lines `name{label="value",...} value
  [timestamp_ms]`, the import format VictoriaMetrics accepts at the same path,
  so a client (or a benchmark) can send the same request to either (ADR 0015).
- `POST /api/v1/write` takes Prometheus remote write 1.0: a protobuf
  `WriteRequest` in one snappy block, what Prometheus and vmagent send from
  their `remote_write`, or the same protobuf in one zstd frame, vmagent's own
  protocol (ADR 0033). The protobuf and snappy are decoded by hand
  (`snappy`, `remote_write`), zstd by the standard library (`compression.zstd`,
  Python 3.14), so there is still no runtime dependency.

`ingest` has one thread, and `serve` is its loop: a request is read, decoded
into samples, handed to the store (`append_batch`: one WAL record per 64 KiB,
one sync per record, the checks run) and answered before the next one is
accepted. The same loop serves the ingest port beside HTTP, when it is given one
(adapters/port/). 204 when every sample was written (or was already: a resent request
is idempotent); 400 with the reasons when some were rejected (the rest are
written, as Prometheus does).

Why one request at a time, and not requests merged into shared syncs by a
thread of their own: the merge is faster with many senders, and costs a queue,
a hand-over of every answer and a second path for `/status`. Python here is
the reference, written to be followed (ADR 0022, ADR 0072): one straight path
from the socket to the answer. The price: a sync per request at least, more bytes in
the WAL with many small requests, and a slow request holds up every other one.

Why the text format exists next to remote write: it is what every exporter
already produces, it's trivial to write by hand (curl), and VictoriaMetrics
accepts it unchanged. JSON was rejected: gregoreo's own invention, which no
existing client speaks.

What it isn't, yet: no auth, no TLS, no gzip, no OpenMetrics extras
(exemplars, `# EOF`), no HELP/TYPE (comments are skipped), no remote write 2.0,
no native histograms.

A text sample without a timestamp gets the time of the request, in
milliseconds, as VictoriaMetrics does. A parsed label set is cached by its
text: a scrape repeats the same series every time, and parsing labels is most
of the work.

Both endpoints turn labels into a series by one rule, `normalize_labels`
(ingest/domain/label_rules.py, docs/adr/0037): empty values dropped, a name
sent twice or no `__name__` refused. So the same labels make the same series
whichever way they came.
"""

import contextlib
import logging
import os
import re
import selectors
import socket
import socketserver
import sys
import time
from collections.abc import Callable, Iterable, Iterator
from compression import zstd
from email.message import Message
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import ClassVar, NoReturn, Protocol, override
from urllib.parse import parse_qs

from gregoreo.ingest.adapters.remote_write import remote_write, snappy
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.adapters.remote_write.status import CONTENT_TYPE as STATUS_CONTENT_TYPE
from gregoreo.ingest.adapters.remote_write.status import render_status
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.domain.label_rules import normalize_labels
from gregoreo.ingest.infrastructure.compactor import Compactor

logger = logging.getLogger(__name__)

PATH = "/api/v1/import/prometheus"
WRITE_PATH = "/api/v1/write"

# The limits on one request, refused with 413 (docs/adr/0033).
#
# MAX_BODY bounds what is read from the socket, on both endpoints. 32 MiB is
# VictoriaMetrics' own default
# (`-maxInsertRequestSize`), so anything a sender can push into the stack
# gregoreo replaces, it can push here too (ADR 0014: the same input path
# into both). Real senders stay far below it: Prometheus sends at most
# `max_samples_per_send` (2000) samples per request, typically some hundreds of KiB.
#
# MAX_DECOMPRESSED bounds what the snappy preamble may ask for. It is checked
# before the output is allocated: that is what stops a 5-byte body from
# making gregoreo allocate 4 GiB. VictoriaMetrics uses 32 MiB for both; 64 MiB
# here is the same order, with room for a body near MAX_BODY that compresses
# a little. The trade-off: the higher it is, the more one request may hold.
# A body that declares exactly MAX_DECOMPRESSED is allocated in full, so
# decoding holds a small multiple of it (both decoders hold the output about
# twice at their peak: snappy's bytearray and its `bytes` copy, zstd's blocks
# and their join; zstd adds a window of at most the limit, see `_unzstd`), and
# the samples as Python objects take several times that. Once, not per sender:
# one request is in memory at a time.
MAX_BODY = 32 * 1024 * 1024
MAX_DECOMPRESSED = 64 * 1024 * 1024

# How long a connection may stay silent: the socket timeout of every read and
# write a handler makes.
#
# A silent client (half a body and then nothing, a network partition) holds up
# every other one, and so their alerts, for this long; ten of them one after
# another, ten times. Longer costs more of that. Shorter drops a sender whose
# network lost a packet or two and was about to resend them (TCP retries after
# a fraction of a second, then twice that, and so on: 5 s leaves room for
# four). A dropped sender resends, which is safe. It bounds a silence, not a
# request: a client that keeps sending a byte at a time is not cut off, and
# keeping such a one away is the job of what stands in front of `ingest`, as
# authentication is.
REQUEST_TIMEOUT = 5.0

# The longest wait for a connection or a build's output: how late a stop, a
# build's timeout or a retry's delay may be noticed.
_IDLE_WAIT_S = 0.5

# What vmagent's old protocol probe (`?get_vm_proto_version=1`) is answered:
# the version of VictoriaMetrics' protocol gregoreo speaks, which is only
# "zstd instead of snappy" (see `decode_write_request`).
VM_PROTO_VERSION = b"1"

# The only message remote write 1.0 has. `proto=` may be absent (1.0 senders
# never set it) or name it; any other name is remote write 2.0
# (io.prometheus.write.v2.Request), which gregoreo does not read.
_V1_MESSAGE = "prometheus.WriteRequest"

# What both decoders hand to append_batch: (labels, timestamp ms, value).
type Samples = list[tuple[dict[str, str], int, float]]

_PAIR = re.compile(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*,?')
_ESCAPES = {"\\\\": "\\", '\\"': '"', "\\n": "\n"}
_ESCAPE = re.compile(r"\\[\\\"n]")


class TextParser:
    """Prometheus text lines -> (labels, timestamp ms, value).

    One parser serves every request: a cache per request would start empty
    every time. The price: a cached dict is handed to every request with that
    label set, so nothing downstream may change it. Nothing does: the store
    copies labels into an immutable `Labels` (tests/test_serve_loop.py,
    `test_cached_label_sets_are_not_changed_by_writing`).
    """

    def __init__(self, max_cached: int = 1_000_000) -> None:
        self._labels: dict[str, dict[str, str]] = {}
        self._max = max_cached

    def parse(
        self, body: str, now_ms: int
    ) -> tuple[list[tuple[dict[str, str], int, float]], list[str]]:
        """Samples, and a message per line that could not be parsed."""

        def _unescape(value: str) -> str:
            return _ESCAPE.sub(lambda m: _ESCAPES[m.group()], value) if "\\" in value else value

        def _parse_labels(head: str) -> dict[str, str]:
            # Pairs as written, not a dict built as it goes: a dict would let a
            # name written twice win with its last value, in silence, and hide
            # the duplicate from `normalize_labels`. The metric name before the
            # brace is one more pair, unless it is absent: then `{__name__="m"}`
            # alone names the metric, as Prometheus' text format allows.
            name, brace, rest = head.partition("{")
            name = name.strip()
            # Two samples with no "\n" between them, only the last with labels,
            # get here as one head: `up 1 5\rcpu{job="a"} 2 5` was stored as a
            # sample of a series named `up 1 5\rcpu`. A plain space did the same.
            if len(name.split()) > 1:
                raise ValueError(f"blank inside the metric name: {head!r}")
            pairs = [("__name__", name)] if name else []
            if brace:
                if not rest.endswith("}"):
                    raise ValueError(f"unterminated labels: {head!r}")
                inside, pos = rest[:-1], 0
                while pos < len(inside):
                    m = _PAIR.match(inside, pos)
                    if m is None:
                        raise ValueError(f"bad labels: {head!r}")
                    pairs.append((m.group(1), _unescape(m.group(2))))
                    pos = m.end()
            try:
                return normalize_labels(pairs)
            except ValueError as e:
                # The head too, as every other line error here names what it read.
                raise ValueError(f"{e}: {head!r}") from None

        samples, errors = [], []
        cache = self._labels
        # Only "\n" ends a line, as in Prometheus' text format; the "\r" of a
        # "\r\n" goes with `strip`. Not `splitlines()`: it also cuts at a lone
        # "\r", \v, \f, U+001C to U+001E, U+0085, U+2028 and U+2029, and each may
        # stand in a label value. `m{a="x<U+2028>y"} 1 5` was a line error and
        # a sample of a series `y"}` nobody sent. The price: samples joined
        # by a bare "\r" are one line, a bad one (or, if the first line is a
        # comment, all of it is that comment).
        for number, raw in enumerate(body.split("\n"), 1):
            line = raw.strip()
            if not line or line[0] == "#":
                continue
            try:
                # The value and timestamp never contain spaces or braces; the
                # labels may contain both, so split from the right.
                end = line.rfind("}")
                head, tail = (line[: end + 1], line[end + 1 :]) if end >= 0 else line.split(None, 1)
                fields = tail.split()
                if len(fields) not in (1, 2):
                    raise ValueError(f"expected value [timestamp], got {tail.strip()!r}")
                labels = cache.get(head)
                if labels is None:
                    # Normalized before it is cached, and a refused head
                    # raises before it gets here: the cache only ever holds
                    # what the store may be given, so a hit needs no check.
                    labels = _parse_labels(head)
                    if len(cache) < self._max:
                        cache[head] = labels
                ts = int(fields[1]) if len(fields) == 2 else now_ms
                samples.append((labels, ts, float(fields[0])))
            except ValueError as e:
                errors.append(f"line {number}: {e}")
        return samples, errors


class Refused(Exception):
    """A request refused as a whole: nothing of it is written.

    `status` is the HTTP answer and `reason` its body, one line.
    """

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(reason)
        self.status = status
        self.reason = reason


def to_samples(series: list[TimeSeries]) -> tuple[Samples, list[str]]:
    """Decoded remote write series -> (samples for append_batch, a reason per series refused).

    Per series:
    - its labels go through `normalize_labels` (empty values dropped; a name
      sent twice, or no `__name__`, refuses the series);
    - native histograms are refused and counted: gregoreo stores floats only.
      The series' float samples, if it has any, are still written.

    A refusal here is per series, not per request: the rest of the request is
    written, and the reasons go into the 400 with the store's own refusals.
    """
    samples: Samples = []
    errors: list[str] = []
    for index, item in enumerate(series):
        try:
            labels = normalize_labels(item.labels)
        except ValueError as refusal:
            errors.append(f"series {index}: {refusal}")
            continue
        if item.histograms:
            errors.append(
                f"series {index}: {item.histograms} native histograms dropped,"
                " only float samples are stored"
            )
        samples.extend((labels, timestamp, value) for timestamp, value in item.samples)
    return samples, errors


def decode_write_request(headers: Message, body: bytes) -> tuple[Samples, list[str]]:
    """One remote write 1.0 request -> (samples, a reason per series refused).

    Raises `Refused` when the request as a whole can't be read: nothing of it
    is then written. The status codes, and why (ADR 0033):

    - 415 for a body in a form gregoreo doesn't read, but the sender might
      send in another: remote write 2.0 (`proto=`), another Content-Type, or
      another Content-Encoding (anything but snappy and zstd). It is the
      answer remote write 2.0's spec defines for an unsupported message or
      encoding, so a sender can fall back.
    - 400 for a body that will never decode: bad snappy, a damaged zstd
      frame (including one that needs a dictionary, or has bytes after it),
      bad protobuf, no Content-Encoding at all.
    - 413 for a body that decodes to more than MAX_DECOMPRESSED: declared by
      the snappy preamble or the zstd frame header, or found while streaming
      a zstd frame that declares nothing.

    Why 4xx and never 5xx for these: Prometheus never resends after a 4xx and
    resends after a 5xx, for as long as its queue holds the batch. A body
    that fails to decode now will fail the same way every time, so a 5xx
    would only make the sender retry it until it gives up, holding back every
    batch behind it. A write is never answered 5xx: a busy `ingest` answers
    late, and a failed one drops the connection (`log_failure_exits`). A sender
    resends after either, which is safe because a resent sample is accepted as
    a duplicate, not refused.
    """

    def _unzstd() -> bytes:
        """One zstd frame -> its content, never more than `limit` (MAX_DECOMPRESSED)
        bytes of it in memory.

        The frame header may declare the content size; senders that compress a
        whole block at once (vmagent) do. Why both checks below, and not only one:
        - A declared size over the limit is refused from the header alone, before
          any decoding: the same rule as snappy's preamble. But the header is the
          sender's word: a streamed frame declares nothing, and a hostile one may
          declare little and hold more (the decoder rejects that, but only after
          producing it).
        - So the decoder is also bounded while it runs: `max_length = limit + 1`
          makes it stop at one byte past the limit, so "over" is known, however
          well the body compresses. The options were decoding in full and
          checking the size after (a 100 KiB body can hold gigabytes, so no), or
          decoding in chunks and counting (more code, same bound).

        What one request may hold here, at its peak: the output twice (the
        standard library collects it in blocks and joins them into one `bytes`
        at the end), so about 2 x `limit`, plus libzstd's window, which is
        capped at `limit` below. Bounded by a few times the limit, not by it.

        Every failure is a Refused: a body that fails once fails every time, so
        400 (never a 5xx, which vmagent would retry for ever), and a distinct
        message per cause so a log line says which one it was.

        One frame per request: bytes after it, or a second frame, are refused.
        `compression.zstd.decompress` would accept concatenated frames, but no
        sender produces them, and a body with something after the frame is more
        likely damaged (or an attempt to hide content) than meant.
        """
        limit = MAX_DECOMPRESSED
        try:
            info = zstd.get_frame_info(body)
        except zstd.ZstdError as e:
            raise Refused(
                400, "zstd frame header is not readable (not a zstd frame, or cut short)"
            ) from e
        if info.dictionary_id:
            raise Refused(
                400, f"zstd frame needs dictionary {info.dictionary_id}, gregoreo has none"
            )
        # None: the frame does not declare its size. The stubs type it int,
        # wrongly (a streamed frame gives None), so `or 0` tests it here.
        if (info.decompressed_size or 0) > limit:
            raise Refused(
                413, f"zstd frame declares {info.decompressed_size} bytes, limit is {limit}"
            )
        # The window is the decoder's other allocation, apart from the output:
        # libzstd's default cap is 2**27 (128 MiB), so a frame could make it
        # hold 128 MiB next to the output, whatever `limit` is. A window never
        # needs to be larger than the content, and content over `limit` is
        # refused anyway, so the cap is the limit's own log: a frame asking for
        # more is refused (400) before a block is decoded. Real frames stay far
        # below it: zstd's levels up to 19 use a window of at most 2**23 (only
        # the --ultra levels 20-22 go to 2**25-2**27), and a one-shot frame, as
        # vmagent sends, has one no larger than its content. Options were libzstd's
        # default (128 MiB a request for nothing) or a smaller cap (it would
        # refuse a legitimate one-shot frame between it and the limit, whose
        # window is its size).
        # (limit - 1).bit_length(): the smallest log whose power holds `limit`,
        # 26 for MAX_DECOMPRESSED (64 MiB).
        window_log_max = zstd.DecompressionParameter.window_log_max
        decompressor = zstd.ZstdDecompressor(options={window_log_max: (limit - 1).bit_length()})
        try:
            raw = decompressor.decompress(body, max_length=limit + 1)
        except zstd.ZstdError as e:
            # libzstd's own reason, so a log line tells damage ("Data corruption
            # detected", a bad checksum) from a window over the cap ("Frame
            # requires too much memory for decoding").
            raise Refused(400, f"zstd frame can't be decoded: {e}") from e
        if len(raw) > limit:
            raise Refused(413, f"zstd frame decodes to more than {limit} bytes")
        if not decompressor.eof:
            # Less than the limit came out and the input is spent: cut short.
            raise Refused(400, "zstd frame is shorter than its content")
        if decompressor.unused_data:
            raise Refused(
                400,
                f"{len(decompressor.unused_data)} bytes after the zstd frame, "
                "one frame is expected",
            )
        return raw

    # No Content-Type at all is read as 1.0 (application/x-protobuf, no
    # `proto=`), as Prometheus' own receiver does. A 2.0 sender always names
    # its message in `proto=`, so a request without the header can only mean
    # 1.0, and refusing it would turn away an old or hand-rolled sender for
    # nothing. Tested for presence first: `get_content_type()` reports an
    # absent header as email's default, text/plain, which is refused below.
    # An empty value (`Content-Type:`) is read as absent too: it names no
    # type, so it says no more than no header. Options were refusing it with
    # 415 (but there is no other form the sender could switch to: it named
    # none) or this. The refusal names the header as sent, not
    # `get_content_type()`, which turns anything it can't parse into
    # text/plain and would make the answer name a type nobody sent.
    sent = (headers.get("Content-Type") or "").strip()
    if sent:
        if headers.get_content_type() != "application/x-protobuf":
            raise Refused(
                415, f"Content-Type {sent!r} is not supported, only application/x-protobuf"
            )
        message = headers.get_param("proto", _V1_MESSAGE)
        if message != _V1_MESSAGE:
            raise Refused(
                415, f"proto={message} is not supported, only {_V1_MESSAGE} (remote write 1.0)"
            )
    encoding = headers.get("Content-Encoding")
    if encoding is None:
        # 400, not 415: the body is not in some other encoding the sender could
        # switch to; the request is malformed (every remote write sender sets it).
        raise Refused(400, "remote write needs Content-Encoding: snappy or zstd")
    encoding = encoding.strip().lower()
    if encoding == "zstd":
        raw = _unzstd()
    elif encoding == "snappy":
        try:
            raw = snappy.decompress(body, MAX_DECOMPRESSED)
        except snappy.TooLarge as e:
            raise Refused(413, str(e)) from e
        except snappy.SnappyError as e:
            raise Refused(400, str(e)) from e
    else:
        raise Refused(415, f"Content-Encoding {encoding!r} is not supported, only snappy and zstd")
    try:
        series = remote_write.decode(raw)
    except remote_write.ProtobufError as e:
        raise Refused(400, str(e)) from e
    return to_samples(series)


def answer(result: BatchResult, errors: list[str]) -> tuple[int, bytes]:
    """One request's answer as (status, body), from its batch's result.

    204 when every sample was written, was a duplicate of one already
    written (a resent request: Prometheus must hear success, or it counts the
    batch as failed), or was dropped as a scraper replica's that isn't its
    cluster's leader (docs/adr/0034: the same, or the replica would resend
    forever). 400 with a line per reason otherwise, after every valid
    sample was written: a refused sample will be refused again, so it must not
    be resent (ADR 0015).

    What the indices in the 400 count (ADR 0033, the answer table):
    - `sample {i}`, a sample the store refused: the i-th, from 0, of the
      samples the request was decoded into, in order. For remote write that
      is every float sample of every series not refused already, series by
      series; for the text format, one per line that parsed. It is not a
      series' index, nor a line number.
    - `series {i}` (remote write, `to_samples`): the i-th series of the
      WriteRequest as sent, from 0.
    - `line {n}` (text format): the line number in the body, from 1.
    Why not translate `sample {i}` back to what was sent: the store sees one
    flat batch, and keeping a map back to series or lines per sample is
    code and memory for a message; a sender can't act on either (it never
    resends a 400), so it only helps a reader of the log.
    """
    errors = errors + [f"sample {i}: {e}" for i, e in result.rejected]
    if errors:
        return 400, ("\n".join(errors) + "\n").encode()
    return 204, b""


def exit_process() -> NoReturn:  # pragma: no cover (it would end the test run)
    """Exit at once with EX_SOFTWARE (70), so the supervisor restarts `ingest`.

    `os._exit`, not `sys.exit`: no cleanup runs, so none can hang on the disk
    that failed, nor touch a store whose memory is no longer trusted."""
    os._exit(70)


@contextlib.contextmanager
def log_failure_exits(fail_stop: Callable[[], NoReturn]) -> Iterator[None]:
    """Fail-stop: an error of what runs inside, a write to the log, ends the process.

    `append_batch` refuses bad samples one by one and never raises for them,
    so what it raises is the log failing (or a bug), and the same goes for a
    frame of the port and a step of a compaction. A write spans several
    records, each synced before the next: some may be durable and applied and
    the rest not, so memory is half applied, and only recovery from the WAL
    makes it whole again. Carrying on
    was rejected: a store that answers from such memory can decide alerts on
    data the WAL doesn't have.

    At once: one critical line, then the exit. No answer, no `close()`, no word
    to the clients that wait. The other option, a tidy exit with a 503 for each
    of them, has steps that can hang on the very disk that failed, and then the
    supervisor sees a process that runs. The cost: a sender's log shows a
    dropped connection, not a reason. It resends, and what was written already
    is a duplicate.

    Only an `Exception`: a SystemExit or a KeyboardInterrupt is no failed log,
    and ends the process by itself."""
    try:
        yield
    except Exception as error:  # noqa: BLE001 (a failed log: exits)
        try:
            logger.critical("the log failed; exiting, recovery replays it", exc_info=error)
        finally:
            # The line may not get out: a log handler of someone's own may
            # raise, or an interrupt come while it is written. Without the
            # exit the loop would go on from half-applied memory. A line that
            # hangs does hold the exit, as one may when standard error is a
            # file on the disk that failed.
            fail_stop()


def handler(
    store: TimeSeriesStore, request_timeout: float, fail_stop: Callable[[], NoReturn]
) -> type[BaseHTTPRequestHandler]:
    """A request handler that writes what it decodes to `store`.

    `request_timeout`: the socket timeout of each read and write (REQUEST_TIMEOUT).
    `fail_stop`: ends the process when the log fails (`log_failure_exits`).

    The container tests' request log (tests/containers/conftest.py) is a
    subclass of this handler that overrides `_read_body` and `_reply`:
    renaming either breaks it, and so does changing `_reply`'s parameters
    (its override must take and pass on the same ones)."""
    parser = TextParser()

    class Handler(BaseHTTPRequestHandler):
        timeout: ClassVar[float | None] = request_timeout

        def do_GET(self) -> None:  # http.server's name
            # The query is ignored, not part of the path: `/status?x=1` is /status
            # (a monitor may add one to defeat a cache on its way).
            path = self.path.partition("?")[0]
            if path == "/health":
                self._reply(200, b"OK")
            elif path == "/status":
                # no-store: the answer is about now; a cache between a monitor
                # and gregoreo would show it a degraded or healthy store that
                # no longer is.
                self._reply(
                    *render_status(store.status_view()),
                    (("Content-Type", STATUS_CONTENT_TYPE), ("Cache-Control", "no-store")),
                )
            else:
                self._reply(404, b"not found\n")

        # HEAD is GET without the body (RFC 9110): the same status and headers,
        # Content-Length included; _reply leaves the body out.
        do_HEAD = do_GET  # http.server's name

        def do_POST(self) -> None:  # http.server's name
            path, _, query = self.path.partition("?")
            try:
                if path == PATH:
                    text = self._read_body().decode("utf-8", errors="replace")
                    samples, errors = parser.parse(text, time.time_ns() // 1_000_000)
                elif path == WRITE_PATH:
                    body = self._read_body()
                    if not body and "get_vm_proto_version" in parse_qs(query):
                        # vmagent up to v1.115 asks before its first write
                        # which protocol to use: 200 and a number >= 1 means
                        # VictoriaMetrics' own, which is this request's body in
                        # zstd. Answering lets it send zstd at once; any other
                        # answer would make it fall back to snappy, which
                        # also works, but ships up to 4x the bytes.
                        #
                        # Only with an empty body, which is what the probe
                        # sends. A body is a write whatever the query says,
                        # so it is decoded and written or refused: a 200
                        # for it would be a 2xx for samples never written.
                        self._reply(200, VM_PROTO_VERSION)
                        return
                    samples, errors = decode_write_request(self.headers, body)
                else:
                    self._reply(404, b"not found\n")
                    return
            except Refused as refused:
                self._reply(refused.status, (refused.reason + "\n").encode())
                return
            with log_failure_exits(fail_stop):
                result = store.append_batch(samples)
            self._reply(*answer(result, errors))

        def _read_body(self) -> bytes:
            """The whole body, read before any answer, unless it is over MAX_BODY.

            Both endpoints read their body here, so both have the same limits."""
            raw = self.headers.get("Content-Length")
            if raw is None:
                # Without it the body's end is unknown: a chunked body (which
                # http.server doesn't decode), or an HTTP/1.0 body that runs
                # to the close. Reading none and going on would answer 204
                # for samples never read. Options were this, reading to the
                # close (a sender keeping the connection open would hang it
                # until the timeout), or decoding chunked (code for a form
                # no remote write sender uses: they all send the length).
                raise Refused(400, "Content-Length is required")
            try:
                length = int(raw)
            except ValueError:
                length = -1
            if length < 0:
                raise Refused(400, f"Content-Length {raw!r} is not a size")
            if length > MAX_BODY:
                # Refused on the header, before a byte is read. The connection
                # then closes with the body unread (HTTP/1.0: one request per
                # connection), and the sender may see a reset instead of the
                # 413. The other option, reading and discarding up to the whole
                # body, spends exactly what the limit is there to save.
                raise Refused(413, f"body of {length} bytes, limit is {MAX_BODY}")
            # Read in full even when the headers already refuse the request
            # (a 415): answering with the body unread could reach the sender
            # as a reset, which it retries as is, instead of the refusal.
            body = self.rfile.read(length)
            if len(body) < length:
                # The client closed before the end: it is gone, and nothing of
                # its request is decoded. A text body cut anywhere may still
                # parse (`m 1 1000` cut to `m 1 10`), as a sample nobody sent.
                # Options were a 400, but Prometheus drops a batch on one, and
                # resends it after a dropped connection (this).
                raise ConnectionResetError(f"{len(body)} of {length} bytes of the body came")
            return body

        def _reply(self, status: int, body: bytes, headers: Iterable[tuple[str, str]] = ()) -> None:
            # Only the headers given: the other answers never had a
            # Content-Type, and a sender of remote write reads only the status.
            self.send_response(status)
            for name, value in headers:
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body and self.command != "HEAD":
                self.wfile.write(body)

        @override
        def log_message(self, format: str, *args: object) -> None:
            pass

    return Handler


class IngestServer(HTTPServer):
    """The listening socket of `serve`'s loop, which asks it for one request at a time."""

    # The listen backlog, where every sender waits while a request is served.
    # socketserver's default of 5 is fewer than the connections one Prometheus
    # opens at once (a shard each, 50 at most by default). A connection past
    # the backlog is dropped, and waits for its sender's SYN to be
    # retransmitted, a second or more later.
    request_queue_size = 128
    # How long `handle_request` waits for a connection by itself: not at all,
    # the loop has waited already. It calls it every round, a connection there
    # or not; with socketserver's default, None, it would block for good, deaf
    # to a stop and to the compaction.
    timeout: float | None = 0

    stopping = False

    def stop(self) -> None:
        """Have the loop end after the request in hand. Only a flag, so it is safe in a
        signal handler, and from any thread."""
        self.stopping = True

    @override
    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        # A client that went away (a reset, a broken pipe) is not gregoreo's
        # error, and happens every day: one line, not a traceback per
        # disconnect. Anything else is a bug, and keeps socketserver's
        # traceback. A client that went silent leaves no line: http.server
        # catches a request's timeout itself, and `log_message` is muted.
        error = sys.exception()
        if isinstance(error, ConnectionError | TimeoutError):
            logger.info("client %s gone: %r", client_address, error)
            return
        super().handle_error(request, client_address)

    @override
    def server_bind(self) -> None:
        # HTTPServer.server_bind resolves the host's FQDN (reverse DNS) only to
        # fill server_name and server_port, which nothing here reads (only
        # http.server's CGI handler does; the bound address is
        # `server_address`). That lookup can take seconds where reverse DNS
        # is slow (a macOS CI runner hung a test on it, before ADR 0052).
        # Bind as plain TCP and leave both unset.
        socketserver.TCPServer.server_bind(self)


class IngestPort(Protocol):
    """What `serve` asks of the ingest port's server, to run it in its loop.

    Its own type here, because an adapter imports no other: `__main__` makes the
    server (adapters/port/port_server.py) and hands it over."""

    def register(self, selector: selectors.BaseSelector) -> None:
        """Have `selector` watch the port's sockets."""

    def serve(self, key: selectors.SelectorKey, mask: int) -> None:
        """Serve one of them that is ready, without waiting. What it raises is the log
        failing, or a bug."""

    def close(self) -> None:
        """Close them all."""


def serve(
    store: TimeSeriesStore,
    host: str = "127.0.0.1",
    port: int = 8428,
    ready: Callable[[IngestServer], None] | None = None,
    *,
    timeout: float = REQUEST_TIMEOUT,
    fail_stop: Callable[[], NoReturn] = exit_process,
    compactor: Compactor | None = None,
    port_server: IngestPort | None = None,
) -> None:
    """Serve ingestion until `IngestServer.stop`. Port 8428 is VictoriaMetrics' default, on purpose.

    The whole of `ingest` is this loop, on the caller's thread: one request,
    one frame of each client of the port that has sent one, then one step of the
    compaction, and again. `ready` is given the server once it is bound. Takes the
    store, the compactor and the port over, and closes them after a stop.

    `fail_stop` ends the process when the log fails, and nothing is closed
    then (`log_failure_exits`). A test's raises instead, something that is not
    an `Exception`: socketserver swallows those, and the loop would go on.

    `compactor`: None compacts nothing, as for a store on a MemoryMedium,
    whose segments no child process could read by path. `port_server`: None serves
    HTTP only."""
    try:
        server = IngestServer((host, port), handler(store, timeout, fail_stop))
    except BaseException:
        if port_server is not None:
            port_server.close()
        store.close()
        raise
    if ready is not None:
        ready(server)
    with selectors.DefaultSelector() as selector:
        selector.register(server, selectors.EVENT_READ)
        if port_server is not None:
            port_server.register(selector)
        while not server.stopping:
            # A build's output is waited for beside the connections. Without
            # it an idle `ingest` would read one pipe's worth (64 KiB) per idle
            # wait, and a `.col` over some 75 MiB never beat its timeout. For
            # this one wait only: the next round may have another build, on a
            # descriptor of the same number, or none.
            output = None if compactor is None else compactor.waits_on()
            if output is not None:
                selector.register(output, selectors.EVENT_READ)
            # No wait with a `.col` to write, so an idle `ingest` finishes it.
            writing = compactor is not None and compactor.state is Compactor.State.WRITING
            found = selector.select(0 if writing else _IDLE_WAIT_S)
            if output is not None:
                selector.unregister(output)
            # Returns at once when nobody waits (`IngestServer.timeout`).
            server.handle_request()
            if port_server is not None:
                # One context for the round. After a failure no other client's frame may
                # be taken, as it would be judged from half-applied memory: `fail_stop`
                # sees to that, as it never returns.
                with log_failure_exits(fail_stop):
                    for key, mask in found:
                        # The rest of what the selector watches is the port's.
                        if key.fileobj not in (server, output):
                            port_server.serve(key, mask)
            # At most one step, so a request that waits goes before the next.
            if compactor is not None:
                with log_failure_exits(fail_stop):
                    compactor.step()
    server.server_close()
    if port_server is not None:
        port_server.close()
    if compactor is not None:
        compactor.close()
    store.close()
