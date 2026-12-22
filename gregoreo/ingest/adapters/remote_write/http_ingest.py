"""Ingestion over HTTP: Prometheus' text format and remote write, merged into group commits.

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

Each request is decoded into samples on its own HTTP thread, then handed to
the one writer thread (`writer.Writer`), which merges whatever waits into one
`append_batch`: one WAL record per 64 KiB, one sync per record, checks run
before any response is sent. 204 when every sample was written (or was
already: a resent request is idempotent); 400 with the reasons when some were
rejected (the rest are written, as Prometheus does); 503 when the writer's
queue is full, the log failed or the server is stopping (resend later).

Why the text format exists next to remote write: it is what every exporter
already produces, it's trivial to write by hand (curl), and VictoriaMetrics
accepts it unchanged. JSON was rejected: gregoreo's own invention, which no
existing client speaks.

What it isn't, yet: no auth, no TLS, no gzip, no OpenMetrics extras
(exemplars, `# EOF`), no HELP/TYPE (comments are skipped), no remote write 2.0,
no native histograms. Requests are served by a thread each
(`ThreadingHTTPServer`), and the store has one owner at a time: `serve`'s
own thread for the first view, then the writer thread (ADR 0033, "Writer
thread", amended 2026-12-22).

A text sample without a timestamp gets the time of the request, in
milliseconds, as VictoriaMetrics does. A parsed label set is cached by its
text: a scrape repeats the same series every time, and parsing labels is most
of the work.

Both endpoints turn labels into a series by one rule, `normalize_labels`
(docs/adr/0037): empty values dropped, a name sent twice or no `__name__`
refused. So the same labels make the same series whichever way they came.
"""

import logging
import re
import socket
import socketserver
import sys
import threading
import time
from collections.abc import Callable, Iterable
from compression import zstd
from dataclasses import replace
from email.message import Message
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from typing import ClassVar, override
from urllib.parse import parse_qs

from gregoreo.ingest.adapters.remote_write import remote_write, snappy
from gregoreo.ingest.adapters.remote_write.remote_write import TimeSeries
from gregoreo.ingest.adapters.remote_write.status import CONTENT_TYPE as STATUS_CONTENT_TYPE
from gregoreo.ingest.adapters.remote_write.status import render_status
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.admission import BatchResult
from gregoreo.ingest.infrastructure.compactor import Compactor
from gregoreo.ingest.infrastructure.writer import (
    MAX_QUEUE,
    Post,
    Unavailable,
    Writer,
    admit_every_request,
    exit_process,
    nothing_after_a_batch,
)

logger = logging.getLogger(__name__)

PATH = "/api/v1/import/prometheus"
WRITE_PATH = "/api/v1/write"

# The limits on one request, refused with 413 (docs/adr/0033).
#
# MAX_BODY bounds what is read from the socket, on both endpoints (the text
# format's too: the writer's queue bounds memory only if each request in it
# is bounded). 32 MiB is VictoriaMetrics' own default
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
# It is a limit *per request in flight*, not in total: a body that declares
# exactly MAX_DECOMPRESSED is allocated in full, so memory for decoding is
# bounded by a small multiple of MAX_DECOMPRESSED (both decoders hold the
# output about twice at their peak: snappy's bytearray and its `bytes` copy,
# zstd's blocks and their join; zstd adds a window of at most the limit,
# see `_unzstd`)
# times the number of requests decoded at once (the HTTP threads decoding),
# plus the decoded samples of the writer's queue, MAX_QUEUE requests.
MAX_BODY = 32 * 1024 * 1024
MAX_DECOMPRESSED = 64 * 1024 * 1024

# How long a connection may stay silent: the socket timeout of every read and
# write a handler makes, and how long closing the server waits for handlers.
#
# Why a bound at all: handler threads are joined before the process exits
# (see _Server), so without one a client that sends half a body and stops (a
# slowloris, or a network partition) would hold off the exit after a log
# failure for ever, hang a SIGTERM shutdown, and keep a thread per idle
# connection. Options were daemon threads alone (no wait, but the 503s still
# being written are cut off, and the senders see resets), no timeout (an
# exit that may never come), or a timeout (this): a stalled client costs at
# most this long. 30 s is Prometheus' default `remote_timeout`: by then the
# sender has given up on the request anyway. It bounds a silence, not a
# request: a slow sender that keeps sending is not cut off.
REQUEST_TIMEOUT = 30.0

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

    One parser, and so one label cache, is shared by every HTTP thread. Why
    shared: `ThreadingHTTPServer` starts a thread per request, so a cache per
    thread would start empty every time. Why no lock: each dict operation is
    atomic, and the one race, two threads missing the same label set at once,
    makes both parse it to equal dicts and one store it; the size check may
    let the cache pass `max_cached` by the number of threads racing, which is
    harmless. The price of sharing: a cached dict is handed to every request
    with that label set, so nothing downstream may change it. Nothing does:
    the store copies labels into an immutable `Labels` (tests/test_writer.py,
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
        for number, raw in enumerate(body.splitlines(), 1):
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


def normalize_labels(pairs: Iterable[tuple[str, str]]) -> dict[str, str]:
    """Label pairs as a sender wrote them -> the series' labels (docs/adr/0037).

    The one rule for every ingest path, so that the same labels make the
    same series whichever way they came:
    - a label with an empty value is dropped: in Prometheus' data model an
      empty value is the same as no label, so m{a="1",b=""} is m{a="1"};
    - a label name sent twice is refused (`duplicate label name 'a'`): which
      value would be meant is a guess, and a guess would make a series the
      sender never had;
    - no `__name__` (absent, or empty and so dropped) is refused
      (`no __name__ label`).

    Why one function the decoders call, and not the rule in each decoder
    (where it was: remote write had it, the text parser kept empty values
    and let the last of two values win), nor the store dropping empty values
    itself: the store gets a dict, so it can't see a name sent twice, and
    silently changing what it was given hides a decoder that forgot the
    rule. The store refuses an empty value instead (its guard in
    `append_batch`), so such a decoder fails loudly.
    """
    labels: dict[str, str] = {}
    seen: set[str] = set()
    for name, value in pairs:
        # Duplicates are checked over the labels as sent, empty ones too:
        # `a=""` next to `a="x"` is still a name sent twice.
        if name in seen:
            raise ValueError(f"duplicate label name {name!r}")
        seen.add(name)
        if value:
            labels[name] = value
    if "__name__" not in labels:
        raise ValueError("no __name__ label")
    return labels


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
    batch behind it. 503 is kept for "nothing wrong with the request, resend
    later" (the store is busy or failed), which is safe because a resent
    sample is accepted as a duplicate, not refused.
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
    """One request's answer as (status, body), from its part of the batch result.

    204 when every sample was written, was a duplicate of one already
    written (a resent request: Prometheus must hear success, or it counts the
    batch as failed), or was dropped as an HA replica's that isn't its
    cluster's leader (docs/adr/0034: the same, or the follower would resend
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


def answer_every_write(result: BatchResult) -> None:
    """`after_write`'s default: every written request gets its own answer."""


def handler(
    writer: Writer,
    request_timeout: float,
    after_write: Callable[[BatchResult], None] = answer_every_write,
) -> type[BaseHTTPRequestHandler]:
    """A request handler that hands what it decodes to `writer`.

    `request_timeout`: the socket timeout of each read and write (REQUEST_TIMEOUT).
    `after_write`: a test hook, see `serve`.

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
                # The writer's last published view, read without a lock and
                # without the writer's queue (see writer.py, "/status"): it
                # answers while the writer is stuck, and says how old it is.
                # The view first, then durable_lsn: the writer sets them in
                # the other order, so durable_lsn read here is at least the
                # view's (writer.py says why, and why no read is torn).
                # No view until the writer starts: serve starts it before it
                # serves, so only a handler given a writer not started meets
                # this, and hears 503, as every request to a writer not
                # running does. Options were an assert (an AssertionError,
                # a 500) or this.
                if (view := writer.status) is None:
                    self._reply(503, b"the writer has not started\n")
                    return
                view = replace(view, durable_lsn=writer.durable_lsn)
                # no-store: the answer is about now; a cache between a monitor
                # and gregoreo would show it a degraded or healthy store that
                # no longer is.
                self._reply(
                    *render_status(view),
                    (("Content-Type", STATUS_CONTENT_TYPE), ("Cache-Control", "no-store")),
                )
            else:
                self._reply(404, b"not found\n")

        # HEAD is GET without the body (RFC 9110): the same status and headers,
        # Content-Length included; _reply leaves the body out.
        do_HEAD = do_GET  # http.server's name

        def do_POST(self) -> None:  # http.server's name
            path, _, query = self.path.partition("?")
            if path == PATH:
                # The same limits as remote write: the writer's queue bounds
                # memory only if every request in it is bounded (MAX_QUEUE).
                try:
                    text = self._read_body().decode("utf-8", errors="replace")
                except Refused as refused:
                    self._reply(refused.status, (refused.reason + "\n").encode())
                    return
                samples, errors = parser.parse(text, time.time_ns() // 1_000_000)
            elif path == WRITE_PATH:
                try:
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
                except Refused as refused:
                    self._reply(refused.status, (refused.reason + "\n").encode())
                    return
            else:
                self._reply(404, b"not found\n")
                return
            try:
                result = writer.submit(samples).result()
                after_write(result)
            except Unavailable as unavailable:
                self._reply(503, (str(unavailable) + "\n").encode())
                return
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
            return self.rfile.read(length)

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


class _Server(ThreadingHTTPServer):
    # Handler threads are joined when the server closes, not left as daemons
    # (ThreadingHTTPServer's default). Why: after a log failure the process
    # exits, and the 503s the handlers are writing must reach the senders
    # first, or they would see a reset. The join has a deadline
    # (`close_timeout`): a handler's socket timeout bounds every read and
    # write, and the deadline bounds whatever else could hold one (a bug),
    # so the exit always follows. socketserver's own join has no deadline,
    # so handlers are tracked here instead (`block_on_close` off).
    daemon_threads = False
    block_on_close = False
    # The listen backlog: socketserver's default of 5 is fewer than the
    # connections one Prometheus opens at once (a shard each). A connection
    # past the backlog is dropped, and waits for its sender's SYN to be
    # retransmitted, a second or more later.
    request_queue_size = 128

    def __init__(
        self,
        address: tuple[str, int],
        handler_class: type[BaseHTTPRequestHandler],
        close_timeout: float,
    ) -> None:
        self.close_timeout = close_timeout
        self._handlers: set[threading.Thread] = set()
        self._handlers_lock = threading.Lock()
        super().__init__(address, handler_class)

    @override
    def process_request_thread(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        with self._handlers_lock:
            self._handlers.add(threading.current_thread())
        try:
            super().process_request_thread(request, client_address)
        finally:
            with self._handlers_lock:
                self._handlers.discard(threading.current_thread())

    @override
    def server_close(self) -> None:
        """Stop listening, then wait for the handlers, at most `close_timeout` in all."""
        super().server_close()
        deadline = time.monotonic() + self.close_timeout
        with self._handlers_lock:
            handlers = list(self._handlers)
        for thread in handlers:
            thread.join(max(0.0, deadline - time.monotonic()))

    @override
    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        # A client that went away (a reset, a broken pipe) or went silent (the
        # request timeout) is not gregoreo's error, and happens every day: one
        # line, not a traceback per disconnect. Anything else is a bug, and
        # keeps socketserver's traceback.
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


def serve(
    store: TimeSeriesStore,
    host: str = "127.0.0.1",
    port: int = 8428,
    ready: Callable[[HTTPServer], None] | None = None,
    *,
    max_queue: int = MAX_QUEUE,
    timeout: float = REQUEST_TIMEOUT,
    on_fatal: Callable[[], None] = exit_process,
    before_submit: Callable[[], None] = admit_every_request,
    after_write: Callable[[BatchResult], None] = answer_every_write,
    compactor: Callable[[Post], Compactor] | None = None,
) -> None:
    """Serve ingestion until shut down. Port 8428 is VictoriaMetrics' default, on purpose.

    Takes the store over: this thread computes the first view and, if that
    fails, closes the store; from the writer thread's start on, only that
    thread calls it, and it is closed when this returns. When the writer
    thread ends other than by a stop (a log failure, or anything else that
    ends it), the server shuts itself down, waits for the handlers to send
    their answers (at most `timeout`), and then calls `on_fatal` (by default
    the process exits; tests inject one that doesn't). After a log failure
    those answers are 503s; after any other end the dying batch's requests
    get none, and their handlers give up at `timeout`. `before_submit` is
    the writer's test hook (see `Writer`): what it raises is answered 503.

    `after_write` is the other test hook: called on the request's own HTTP
    thread with its part of the batch result, once that is durable and
    checked; what it raises (an `Unavailable`) is answered 503 in place of
    the request's answer. The container tests use it to lose the answer to
    a written batch, so the sender resends what gregoreo already has, the
    case a timeout or a dropped connection makes in production. Why a hook:
    a lost answer can't be made from outside without a proxy that cuts
    connections (one more image to pin, and timing that decides whether
    the batch was written first); killing the process would lose it too,
    but also whatever is in flight. It is on the HTTP thread, not the
    writer's, so it holds up no one else's answer, and the request log can
    read the result there. One call of an empty function per request.

    `compactor`: makes the segment compaction's Compactor, given the
    writer's `post` (compactor.disk_compactor, for a store on a disk; None,
    the default, compacts nothing, as for a store on a MemoryMedium, whose
    segments no child process could read by path). Its `maybe_start` runs
    after every batch and once at start (a backlog the last run left), and
    it is closed (its child killed) after the writer stopped.
    """
    failed = threading.Event()

    def fatal() -> None:
        # On the writer thread. After a log failure every waiting request
        # has its LogFailed; when the thread's `finally` calls this instead,
        # no refusal is set, and the dying batch's requests are answered by
        # nobody until their handlers' deadline. Stop serving; the exit
        # itself waits until the handlers answered or gave up.
        # The server is bound before the writer starts (below), so whatever
        # fails on the writer thread, a request or a posted item, finds it:
        # `server` is read from this scope when fatal() runs, never declared
        # empty before it, so it is there by construction order.
        # If serve_forever hasn't started yet, shutdown() waits for it to
        # start and see the request, which it does at once.
        failed.set()
        server.shutdown()

    # The Compactor needs the writer's post, and the writer the Compactor's
    # maybe_start: the Compactor is made first, with a post that looks the
    # writer up when called. It is only called from a job, which starts
    # after the writer exists (maybe_start runs on the writer thread).
    # Options were a setter on one of them (a half-built object in
    # between) or this.
    background = None if compactor is None else compactor(lambda work: writer.post(work))
    writer = Writer(
        store,
        max_queue=max_queue,
        on_fatal=fatal,
        before_submit=before_submit,
        after_batch=nothing_after_a_batch if background is None else background.maybe_start,
    )
    try:
        # Bound first, then the writer started, then the first item posted.
        # The writer runs posted items from the moment it starts, not only
        # once a request reaches it: the backlog's maybe_start, posted here,
        # may fail (a disk error creating the `.col`) before the server
        # would have been bound, and a fatal() with no server to shut down
        # left the process up, failed, answering 503, never exiting 70.
        # Options were binding first (chosen: one order, and nothing can
        # reach the writer before there is a server) or a fatal() that
        # handles a missing server by exiting on its own (a second exit
        # path, which would skip answering what waits and joining the
        # handlers). Binding before the writer starts accepts no request
        # early: connections wait in the listen backlog until serve_forever.
        server = _Server((host, port), handler(writer, timeout, after_write), close_timeout=timeout)
        try:
            # Inside: a writer that can't start (its first view raised)
            # leaves a bound server to close, as any other way out does.
            writer.start()
            if background is not None:
                writer.post(background.maybe_start)
            if ready is not None:
                ready(server)
            server.serve_forever()
        finally:
            # This order: the writer first, so requests still queued get their
            # 503; then the server, whose close joins the handler threads,
            # which can only finish once they have their answers.
            writer.stop()
            server.server_close()
    finally:
        writer.stop()  # a no-op, unless the server could not even be bound
        # After the writer: nothing posts to a stopped writer's store, and
        # a build in flight is killed rather than waited for.
        if background is not None:
            background.close()
    if failed.is_set():
        on_fatal()
