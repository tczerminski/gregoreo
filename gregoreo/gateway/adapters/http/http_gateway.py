"""The gateway's HTTP: a request becomes samples, the samples are settled with `ingest`,
and the outcome becomes a status (docs/adr/0080; the table of answers: docs/adr/0033).

- `POST /api/v1/write`: Prometheus remote write 1.0, a protobuf `WriteRequest` in one
  snappy block, or in one zstd frame, which is vmagent's own protocol. Both are read with
  the standard library alone (`remote_write`, `snappy`, `compression.zstd`).
- `POST /api/v1/import/prometheus`: the text format (`text_format`).
- `GET /health`: `ingest` can be written to. `GET /status`: `ingest` has no open problem,
  and the oldest notification it owes is not overdue.

The gateway has one thread, and `serve` is its loop: a request is read, settled and
answered before the next connection is accepted. Options were a thread per connection (a
slow sender holds up nobody, but the one stream to `ingest` then needs a lock or a queue,
and every answer a hand-over), an event loop (the same by other means, and the standard
library's HTTP server does not run on one) or this. Python is the reference, one straight
path from the socket to the answer (docs/adr/0022, docs/adr/0072). Cost: a slow request
holds up every other one, `/health` included.

What it isn't: no auth, no TLS, no gzip, no remote write 2.0, no native histograms.
"""

import io
import logging
import re
import socket
import socketserver
import sys
import time
from collections.abc import Callable, Iterable
from compression import zstd
from email.message import Message
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import ClassVar, override
from urllib.parse import parse_qs

from gregoreo.gateway.adapters.http import remote_write, snappy, text_format
from gregoreo.gateway.adapters.http.status import CONTENT_TYPE as STATUS_CONTENT_TYPE
from gregoreo.gateway.adapters.http.status import render_status
from gregoreo.gateway.application.ingest_stream import (
    Blamed,
    IngestStream,
    Outcome,
    SomeRefused,
    Unknown,
    Unsettled,
)
from gregoreo.gateway.domain.packing import ReportedSample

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
# the samples as Python objects take far more, by what the body holds. Once, not
# per sender: one request is in memory at a time.
#
# How much more, as a peak per decoded byte: 12 for text lines of about 100 bytes with a
# name, four labels and a timestamp; 76 for lines `m 1`; 82 for empty samples of one
# series, which 415 bytes of zstd hold 2 million of; 123 for lines `x`, each an error.
# Measured 2026-12-24 in the project's container (CPython 3.14.11): VmHWM of a process
# that decodes 4 MiB and builds the answer, less what it was with the body alone. Those
# 415 bytes sent to a gateway with a real `ingest` kept it busy for 19 s. So the limits do
# not stop a hostile sender: by proportion (not run) a few KB that decode to 64 MiB hold
# the gateway for minutes and take gigabytes. Senders are trusted, as there is no
# authentication.
MAX_BODY = 32 * 1024 * 1024
MAX_DECOMPRESSED = 64 * 1024 * 1024

# How long a connection may stay silent: the socket timeout of every read and write a
# handler makes.
#
# A silent client holds up every other one for this long; ten of them one after another,
# ten times. Longer costs more of that. Shorter drops a sender whose network lost a packet
# or two and was about to resend them (TCP retries after a fraction of a second, then
# twice that, and so on: 5 s leaves room for four). A dropped sender resends, which is
# safe. It bounds a silence, not a request: a client that sends a byte at a time is not cut
# off, and keeping such a one away is the job of what stands in front of the gateway.
#
# For the answer it is stricter: the timeout of a send covers the whole of it, also when the
# client reads all the time. That cuts off only an answer of many MB, a 400 with a line for
# each of very many refusals.
REQUEST_TIMEOUT = 5.0

# The longest wait for a connection: how late a stop may be noticed, and how often the loop
# wakes with nothing to do.
_IDLE_WAIT_S = 0.5

# What vmagent's old protocol probe (`?get_vm_proto_version=1`) is answered:
# the version of VictoriaMetrics' protocol gregoreo speaks, which is only
# "zstd instead of snappy" (see `decode_write_request`).
VM_PROTO_VERSION = b"1"

# The only message remote write 1.0 has. `proto=` may be absent (1.0 senders
# never set it) or name it; any other name is remote write 2.0
# (io.prometheus.write.v2.Request), which gregoreo does not read.
_V1_MESSAGE = "prometheus.WriteRequest"

# A header line: a name of the characters HTTP allows in one, the colon at once, a value
# without a CR or a NUL (RFC 9110, section 5.5), and the end of the line, for which LF alone
# will do (RFC 9112, section 2.2).
_HEADER_LINE = re.compile(rb"[!#$%&'*+.^_`|~0-9A-Za-z-]+:[^\r\n\0]*\r?\n")


class Refused(Exception):
    """A request refused as a whole: nothing of it is written.

    `status` is the HTTP answer and `reason` its body, one line.
    """

    def __init__(self, status: int, reason: str) -> None:
        super().__init__(reason)
        self.status = status
        self.reason = reason


def decode_write_request(headers: Message, body: bytes) -> tuple[list[ReportedSample], list[str]]:
    """One remote write 1.0 request -> (samples in the order sent, a line per series with
    native histograms, which are counted and dropped: gregoreo stores floats only).

    Raises `Refused` when the request as a whole can't be read: nothing of it
    is then written. The status codes, and why (docs/adr/0033):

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
    batch behind it.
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
    samples = [(item.labels, at, value) for item in series for at, value in item.samples]
    dropped = [
        f"series {index}: {item.histograms} native histograms dropped,"
        " only float samples are stored"
        for index, item in enumerate(series)
        if item.histograms
    ]
    return samples, dropped


def answer(outcome: Outcome, errors: list[str]) -> tuple[int, bytes]:
    """One request's answer as (status, body): what became of its samples, and `errors`,
    what could not be read of it.

    - 503 when some samples are unsettled, whatever else is known. The sender sends the
      request again; with a 400 for the rest it would drop samples nobody has judged.
    - 400 when anything was refused or not read, a line for each, every other sample being
      written. Sent again it would be refused again.
    - 400 when a frame of the request is to blame for the end of the stream. A 503 would
      have it end every stream to come. This is the one 400 that leaves samples unwritten
      that nobody refused, so it says so.
    - 204 otherwise.

    What the indices count: `sample {i}` the samples the request was decoded into, from 0;
    `series {i}` the series of a `WriteRequest` as sent, from 0; `line {n}` the lines of a
    text, from 1. `sample {i}` is not translated back to a line or a series: that is a map
    per sample for a message no sender acts on.
    """
    if isinstance(outcome, Unsettled):
        return 503, f"{outcome.reason}\n".encode()
    lines = errors
    if isinstance(outcome, SomeRefused):
        lines = errors + [f"sample {index}: {why}" for index, why in outcome.reasons]
    elif isinstance(outcome, Blamed):
        lines = [*errors, f"{outcome.text}; that frame is not written, those after it not sent"]
    if lines:
        return 400, ("\n".join(lines) + "\n").encode()
    return 204, b""


def handler(stream: IngestStream, request_timeout: float) -> type[BaseHTTPRequestHandler]:
    """A request handler that settles what it decodes on `stream`.

    `request_timeout`: the socket timeout of each read and write (REQUEST_TIMEOUT)."""

    class Handler(BaseHTTPRequestHandler):
        timeout: ClassVar[float | None] = request_timeout

        class HeaderLines(io.BufferedIOBase):
            """`source` for as long as http.server reads the header: keeps each line."""

            def __init__(self, source: io.BufferedIOBase) -> None:
                self._source = source
                self.lines: list[bytes] = []

            @override
            def readline(self, size: int | None = -1, /) -> bytes:
                line = self._source.readline(size)
                self.lines.append(line)
                return line

        @override
        def parse_request(self) -> bool:
            """As http.server's, and a 400 for a header with a line that is none.

            Its parser is one for mail and drops what it cannot read: a line, or that line
            and all that follow. A Content-Length or a Transfer-Encoding can be in what it
            drops (`Transfer-Encoding : chunked`), and the body would then be read by a
            length that a proxy on the way did not go by. A bare CR ends a line to it, and to
            nobody else. So every line is judged, whatever it says and whatever the method.

            Options were the parser's own `defects` (it has none for a bare CR, a folded line
            or a mailbox's `From `), reading the header here (http.server's limits and their
            431 would be here again) or its lines on their way to http.server (this).
            """
            source = self.rfile
            self.rfile = header = self.HeaderLines(source)
            try:
                if not super().parse_request():
                    return False
            finally:
                self.rfile = source
            # The last one is the empty line that ends the header, or nothing at the end of
            # the connection.
            for number, line in enumerate(header.lines[:-1], 1):
                if _HEADER_LINE.fullmatch(line) is None:
                    self._reply(400, b"header line %d is not a name, a colon, a value\n" % number)
                    return False
            return True

        def do_GET(self) -> None:  # http.server's name
            # The query is ignored, not part of the path: `/status?x=1` is /status
            # (a monitor may add one to defeat a cache on its way).
            path = self.path.partition("?")[0]
            if path == "/health":
                # 200 also with a problem open: samples can be written.
                state = stream.state()
                if isinstance(state, Unknown):
                    self._reply(503, f"{state.reason}\n".encode())
                else:
                    self._reply(200, b"OK")
            elif path == "/status":
                # no-store: the answer is about now, and a cache on its way to a monitor
                # would show a state that is no longer so.
                self._reply(
                    *render_status(stream.state()),
                    (("Content-Type", STATUS_CONTENT_TYPE), ("Cache-Control", "no-store")),
                )
            else:
                self._reply(404, b"not found\n")

        # HEAD is GET without the body (RFC 9110): the same status and headers,
        # Content-Length included; _reply leaves the body out.
        do_HEAD = do_GET  # http.server's name

        def do_POST(self) -> None:  # http.server's name
            def read_body() -> bytes:
                """The whole body, read before any answer, unless it is over MAX_BODY.

                Every POST, one to an unknown path too, so all have the same limits."""
                if "Transfer-Encoding" in self.headers:
                    # The body is then not what a Content-Length says, and http.server
                    # decodes none: the frames of a chunked body would be read as text, and
                    # may parse. Options were decoding chunked (code for a form no remote
                    # write sender uses: they all send the length), going by the length
                    # (a proxy on the way may have gone by the other) or this, as RFC 9112
                    # allows. Any value, `identity` and an empty one too: no sender needs one.
                    raise Refused(400, "Transfer-Encoding is not supported, only Content-Length")
                if len(set(self.headers.get_all("Content-Length", []))) > 1:
                    # Two readings of where the request ends: a proxy on the way may have
                    # taken the other one, and a body cut short may still parse, as a
                    # sample nobody sent. Options were taking the first, as http.server's
                    # headers do, or this, as RFC 9110 has it. The same length twice has
                    # one reading, and is taken.
                    raise Refused(400, "Content-Length is given with two different values")
                raw = self.headers.get("Content-Length")
                if raw is None:
                    # Without it the body's end is unknown: an HTTP/1.0 body may run
                    # to the close. Reading none and going on would answer 204
                    # for samples never read. Options were this, or reading to the
                    # close (a sender keeping the connection open would hang it
                    # until the timeout).
                    raise Refused(400, "Content-Length is required")
                # ASCII digits, as HTTP has it. Python's `int` alone also takes `1_0` and `+8`,
                # and refuses over 4,300 digits; 19 are far more than any body has. HTTP allows
                # blanks around the value, and http.server leaves those after it.
                digits = raw.strip(" \t")
                if re.fullmatch(r"[0-9]{1,19}", digits) is None:
                    raise Refused(400, f"Content-Length {raw!r} is not a size")
                length = int(digits)
                if length > MAX_BODY:
                    # Refused on the header, before a byte is read. The connection
                    # then closes with the body unread (HTTP/1.0: one request per
                    # connection), and the sender may see a reset instead of the
                    # 413. The other option, reading and discarding up to the whole
                    # body, spends exactly what the limit is there to save.
                    raise Refused(413, f"body of {length} bytes, limit is {MAX_BODY}")
                # Read in full even when the path or the headers already refuse the
                # request (404, 415): answering with the body unread could reach the
                # sender as a reset, which it retries as is, instead of the refusal.
                body = self.rfile.read(length)
                if len(body) < length:
                    # The client closed before the end: it is gone, and nothing of
                    # its request is decoded. A text body cut anywhere may still
                    # parse (`m 1 1000` cut to `m 1 10`), as a sample nobody sent.
                    # Options were a 400, but Prometheus drops a batch on one, and
                    # resends it after a dropped connection (this).
                    raise ConnectionResetError(f"{len(body)} of {length} bytes of the body came")
                return body

            path, _, query = self.path.partition("?")
            try:
                body = read_body()
                if path == PATH:
                    # The time of the request for a sample without one: this gateway's clock.
                    samples, errors = text_format.parse(body, time.time_ns() // 1_000_000)
                elif path == WRITE_PATH:
                    if not body and "get_vm_proto_version" in parse_qs(query):
                        # vmagent up to v1.115 asks before its first write
                        # which protocol to use: 200 and a number >= 1 means
                        # VictoriaMetrics' own, which is this request's body in
                        # zstd. Any other answer would make it fall back to
                        # snappy, which ships up to 4x the bytes.
                        #
                        # Only with an empty body, which is what the probe
                        # sends. A body is a write whatever the query says: a
                        # 200 for it would be a 2xx for samples never written.
                        self._reply(200, VM_PROTO_VERSION)
                        return
                    samples, errors = decode_write_request(self.headers, body)
                else:
                    self._reply(404, b"not found\n")
                    return
            except Refused as refused:
                self._reply(refused.status, (refused.reason + "\n").encode())
                return
            self._reply(*answer(stream.settle(samples), errors))

        def _reply(self, status: int, body: bytes, headers: Iterable[tuple[str, str]] = ()) -> None:
            self.send_response(status)
            for name, value in headers:
                self.send_header(name, value)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        @override
        def log_message(self, format: str, *args: object) -> None:
            pass

    return Handler


class GatewayServer(HTTPServer):
    """The listening socket of `serve`'s loop, which asks it for one request at a time."""

    # The listen backlog, where every sender waits while a request is served.
    # socketserver's default of 5 is fewer than the connections one Prometheus
    # opens at once (a shard each, 50 at most by default). A connection past
    # the backlog is dropped, and waits for its sender's SYN to be
    # retransmitted, a second or more later.
    request_queue_size = 128
    # How long `handle_request` waits for a connection. With socketserver's default, None,
    # it would wait for good, and the loop would not see a stop.
    timeout: float | None = _IDLE_WAIT_S

    stopping = False

    def stop(self) -> None:
        """Have the loop end after the request in hand. Only a flag, so it is safe in a
        signal handler."""
        self.stopping = True

    @override
    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
        # A client that went away (a reset, a broken pipe) is not gregoreo's
        # error, and happens every day: one line, not a traceback per
        # disconnect. Anything else is a bug, and keeps socketserver's
        # traceback. A client that went silent does not come here and leaves no
        # line: http.server ends its connection itself, and says so only to
        # `log_message`, which is muted.
        error = sys.exception()
        if isinstance(error, ConnectionError):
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
    stream: IngestStream, host: str, port: int, ready: Callable[[GatewayServer], object]
) -> None:
    """Serve until `GatewayServer.stop`, on the caller's thread. `ready` is given the server
    once it is bound. Before that, if the address cannot be had: OSError, or OverflowError
    for a port that is no port."""
    with GatewayServer((host, port), handler(stream, REQUEST_TIMEOUT)) as server:
        ready(server)
        while not server.stopping:
            server.handle_request()
