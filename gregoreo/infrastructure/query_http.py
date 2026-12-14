"""`gregoreo query`'s HTTP: the shard explorer's API and its live stream, read-only
(docs/adr/0031, 0032).

Routing and framing only. Every answer is a `LiveShard`'s
(application/live_shard.py), which builds it from the evidence contract
(application/evidence.py); this module turns a request target into a call
and the answer into bytes, and refuses what it can't route:

    GET /                                               the page
    GET /api/shard                                      what burns, what is broken
    GET /api/checks/{name}                              a check and its episodes
    GET /api/alerts/{check}/{group_key}/{opening_lsn}   an episode's evidence
    GET /api/timeline?before=LSN&limit=N                the shard's facts, newest first
    GET /api/series?check=&group_key=&opening_lsn=      an episode's chart
    GET /events[?after=ID]                              the live stream (SSE)

Every JSON answer carries `lsn`, the last audit entry folded. A chart is
named by its episode, never by labels: the series it shows is the one the
episode's facts name (chart.py), so the API can't be asked to chart a
series as if an alert were about it.

Refusals, each with a JSON `{"error": ...}` and nothing changed (nothing
here writes; a refusal is answered before any answer is built):

- 400 for a target that is not well formed: a character outside printable
  ASCII (a client must percent-encode), a `%` not followed by two hex
  digits, bytes that are not UTF-8 once decoded, a group key that is not
  16 lowercase hex digits, an LSN or a limit that is not a canonical
  decimal in range, a parameter the route doesn't take, given twice, or
  without `=`, a required one missing.
- 404 for a route that doesn't exist, and a check or episode the audit
  doesn't hold (yet: the same request may answer 200 once it does).
- 405 for any method but GET, with `Allow: GET`.

Path segments are percent-decoded one by one, after the split: a check
named "a/b" is `/api/checks/a%2Fb`. Query values decode `+` as a space, as
a form does; in a path `+` is itself.

The live stream, and why SSE. Options were:

- polling, a GET of each section every 2 s: simplest, and wasteful (every
  client asks for every section whether anything changed or not) and
  laggy (up to 2 s, plus the poll's own);
- Server-Sent Events (chosen): one long GET, one way, server to browser,
  which is the only way facts flow here; the browser reconnects by itself
  and sends the last event's id as `Last-Event-ID`, and an id that is the
  position of the last entry sent makes the reconnect exact; plain HTTP,
  so the standard library serves it with a thread per client;
- WebSocket: two-way, which nothing here needs (the page sends nothing
  but GETs), and a handshake and framing the standard library lacks.

The stream's framing (`sse_frame`), per the SSE spec: `event:` is `delta`
or `reset`, `id:` the event's position, then the data, one `data:` line per
line of it (split at CR LF, CR or LF, which a client joins back with LF), a
blank line to end the event. A comment line (`: keepalive`) every 15 s of
quiet keeps proxies from timing the stream out and finds a client that went
away: its write fails and its thread ends.
"""

import json
import logging
import re
import socketserver
import sys
import threading
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer

from gregoreo.application.live_shard import (
    COALESCE_S,
    KEEPALIVE_S,
    POLL_INTERVAL_S,
    UNKNOWN,
    Event,
    LiveShard,
    Position,
    parse_event_id,
)

logger = logging.getLogger(__name__)

DEFAULT_PORT = 9091
REQUEST_TIMEOUT = 30.0
"""A connection's socket timeout: a client that stops reading its stream
holds its thread at most this long once the socket's buffer is full."""

MAX_LIMIT = 1000
DEFAULT_LIMIT = 100

_JSON = "application/json; charset=utf-8"
_HTML = "text/html; charset=utf-8"
_PRINTABLE = re.compile(r"[\x21-\x7e]*")
_BAD_ESCAPE = re.compile(r"%(?![0-9A-Fa-f]{2})")
# Canonical decimals: no sign, no leading zero, at most 19 digits (an int64).
_DECIMAL = re.compile(r"0|[1-9][0-9]{0,18}")
_GROUP_KEY = re.compile(r"[0-9a-f]{16}")

_PAGE = b"""<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>gregoreo query</title></head>
<body>
<h1>gregoreo query</h1>
<p>The shard as its audit tells it, as JSON:</p>
<ul>
<li><a href="/api/shard">/api/shard</a></li>
<li><a href="/api/timeline">/api/timeline</a></li>
</ul>
</body>
</html>
"""


@dataclass(frozen=True)
class Reply:
    """A whole answer: status, body and its content type, and extra headers."""

    status: int
    body: bytes
    content_type: str = _JSON
    headers: tuple[tuple[str, str], ...] = ()


@dataclass(frozen=True)
class Stream:
    """The live stream, for a client at `after` (None: from now; UNKNOWN: an id
    that isn't a position, which gets a reset)."""

    after: Position | None


class _BadRequest(Exception):
    """A target that is not well formed: 400, with this message."""


def _json(answer: object, status: int = 200, headers: tuple[tuple[str, str], ...] = ()) -> Reply:
    # allow_nan=False: the answers spell NaN and the infinities as strings
    # (facts.number); a bare one slipping past would fail here, not in a client.
    body = json.dumps(answer, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return Reply(status, body.encode(), _JSON, headers)


def _error(status: int, message: str, headers: tuple[tuple[str, str], ...] = ()) -> Reply:
    return _json({"error": message}, status, headers)


def _decode(text: str, what: str, *, form: bool = False) -> str:
    """Percent-decoded, strictly: a stray `%` or bytes that aren't UTF-8 are a 400,
    never a guess (urllib's `unquote` would keep the `%`, or put U+FFFD in)."""
    if _BAD_ESCAPE.search(text):
        raise _BadRequest(f"{what} {text!r}: a % must be followed by two hex digits")
    if form:
        text = text.replace("+", " ")
    try:
        return urllib.parse.unquote_to_bytes(text).decode("utf-8")
    except UnicodeDecodeError:
        raise _BadRequest(f"{what} {text!r} is not UTF-8 once percent-decoded") from None


def _parse(target: str) -> tuple[list[str], dict[str, str]]:
    """The target's path segments and query parameters, each decoded."""
    if not _PRINTABLE.fullmatch(target):
        raise _BadRequest("the target holds a space, a control or a non-ASCII character")
    if not target.startswith("/"):
        raise _BadRequest(f"the target {target!r} is not a path")
    path, _, query = target.partition("?")
    segments = [_decode(segment, "path segment") for segment in path[1:].split("/")]
    params: dict[str, str] = {}
    for pair in query.split("&") if query else ():
        if "=" not in pair:
            raise _BadRequest(f"parameter {pair!r} has no '='")
        raw_name, _, raw_value = pair.partition("=")
        name = _decode(raw_name, "parameter name", form=True)
        if name in params:
            raise _BadRequest(f"parameter {name!r} is given twice")
        params[name] = _decode(raw_value, f"parameter {name!r}", form=True)
    return segments, params


def _only(params: dict[str, str], *names: str) -> None:
    for name in params:
        if name not in names:
            taken = ", ".join(names) if names else "none"
            raise _BadRequest(f"parameter {name!r} is not taken here (taken: {taken})")


def _required(params: dict[str, str], name: str) -> str:
    if name not in params:
        raise _BadRequest(f"parameter {name!r} is required")
    return params[name]


def _lsn(text: str, what: str) -> int:
    if not _DECIMAL.fullmatch(text):
        raise _BadRequest(f"{what} {text!r} is not an LSN (a decimal, no sign, no leading zero)")
    return int(text)


def _group_key(text: str) -> str:
    if not _GROUP_KEY.fullmatch(text):
        raise _BadRequest(f"group key {text!r} is not 16 lowercase hex digits")
    return text


def _limit(text: str) -> int:
    if not _DECIMAL.fullmatch(text) or not 1 <= int(text) <= MAX_LIMIT:
        raise _BadRequest(f"limit {text!r} is not a number from 1 to {MAX_LIMIT}")
    return int(text)


def _found(answer: object | None, what: str) -> Reply:
    return _error(404, f"the audit holds no {what} (yet)") if answer is None else _json(answer)


def respond(
    live: LiveShard, method: str, target: str, last_event_id: str | None = None
) -> Reply | Stream:
    """The answer to `method target` (and the stream's `Last-Event-ID`): never
    raises for any target, see the module docstring for the refusals."""
    if method != "GET":
        return _error(405, f"{method} is not served: the API is read-only", (("Allow", "GET"),))
    try:
        return _route(live, *_parse(target), last_event_id)
    except _BadRequest as refusal:
        return _error(400, str(refusal))


def _route(
    live: LiveShard, segments: list[str], params: dict[str, str], last_event_id: str | None
) -> Reply | Stream:
    match segments:
        case [""]:
            _only(params)
            return Reply(200, _PAGE, _HTML)
        case ["api", "shard"]:
            _only(params)
            return _json(live.shard())
        case ["api", "checks", name]:
            _only(params)
            return _found(live.check(name), f"check named {name!r}")
        case ["api", "alerts", name, key, opened]:
            _only(params)
            key, lsn = _group_key(key), _lsn(opened, "opening LSN")
            return _found(live.alert(name, key, lsn), f"episode {name}/{key}/{lsn}")
        case ["api", "timeline"]:
            _only(params, "before", "limit")
            before = params.get("before")
            limit = _limit(params.get("limit", str(DEFAULT_LIMIT)))
            return _json(live.timeline(None if before is None else _lsn(before, "before"), limit))
        case ["api", "series"]:
            _only(params, "check", "group_key", "opening_lsn")
            name = _required(params, "check")
            key = _group_key(_required(params, "group_key"))
            lsn = _lsn(_required(params, "opening_lsn"), "opening LSN")
            return _found(live.series(name, key, lsn), f"episode {name}/{key}/{lsn}")
        case ["events"]:
            _only(params, "after")
            return Stream(_after(params.get("after"), last_event_id))
    return _error(404, "no such route")


def _after(param: str | None, header: str | None) -> Position | None:
    """Where a stream starts. The header wins: it is what the browser sends on its
    own reconnect, past the page's `after`. An unreadable header gets a reset
    (UNKNOWN): the client holds something this process can't place, where a
    malformed `after` is the page's bug, a 400."""
    if header:
        position = parse_event_id(header)
        return UNKNOWN if position is None else position
    if param is None:
        return None
    position = parse_event_id(param)
    if position is None:
        raise _BadRequest(f"after {param!r} is not an event id (offset-index)")
    return position


_LINE_BREAK = re.compile(r"\r\n|\r|\n")


def sse_frame(event: Event | None) -> bytes:
    """An event as SSE writes it, or a keepalive comment for None."""
    if event is None:
        return b": keepalive\n\n"
    lines = [f"event: {event.kind}", f"id: {event.id}"]
    lines += [f"data: {line}" for line in _LINE_BREAK.split(event.data)]
    return ("\n".join(lines) + "\n\n").encode()


def handler(coalesce: float, keepalive: float, timeout: float) -> type[BaseHTTPRequestHandler]:
    """The request handler, over the server's `live`."""

    class Handler(BaseHTTPRequestHandler):
        server: _Server

        def answer(self, method: str) -> None:
            reply = respond(self.server.live, method, self.path, self.headers.get("Last-Event-ID"))
            if isinstance(reply, Stream):
                self.stream(reply.after)
                return
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.content_type)
            self.send_header("Content-Length", str(len(reply.body)))
            self.send_header("Cache-Control", "no-store")
            for name, value in reply.headers:
                self.send_header(name, value)
            self.end_headers()
            if method != "HEAD":
                self.wfile.write(reply.body)

        def stream(self, after: Position | None) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.close_connection = True
            # wfile is unbuffered (wbufsize 0): each write is on the wire at
            # once, and a client gone fails the write that finds it.
            write = self.wfile.write
            try:
                write(b": connected\n\n")
                self.server.live.follow(
                    after,
                    lambda event: write(sse_frame(event)),
                    coalesce=coalesce,
                    keepalive=keepalive,
                )
            except ConnectionError, TimeoutError:
                pass  # the client went away, or stopped reading: its thread ends here

        def log_message(self, *args) -> None:
            pass  # a line per request is noise; the answers say what went wrong

    Handler.timeout = timeout
    # One method per verb, as http.server dispatches (do_GET, do_POST, ...):
    # every verb but GET gets its 405 from `respond`, which names it.
    for verb in ("GET", "HEAD", "POST", "PUT", "DELETE", "PATCH", "OPTIONS"):
        setattr(Handler, f"do_{verb}", lambda self, verb=verb: self.answer(verb))
    return Handler


class _Server(ThreadingHTTPServer):
    # Daemon threads: a stream ends when `live` stops (serve_query's exit), a
    # JSON answer when it is written; nothing is left to drain, unlike
    # `ingest`'s answers to writes (http_ingest.py), so no join.
    daemon_threads = True
    request_queue_size = 64

    def __init__(
        self,
        address: tuple[str, int],
        handler_class: type[BaseHTTPRequestHandler],
        live: LiveShard,
    ) -> None:
        self.live = live
        super().__init__(address, handler_class)

    def server_bind(self) -> None:
        # No reverse DNS for server_name (http_ingest.py's _Server says why).
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name, self.server_port = str(host), int(port)

    def handle_error(self, request, client_address) -> None:
        # A client that went away is everyday, not a traceback; anything else is a bug.
        if isinstance(sys.exception(), ConnectionError | TimeoutError):
            logger.info("client %s gone", client_address)
            return
        super().handle_error(request, client_address)


def serve_query(
    live: LiveShard,
    host: str,
    port: int,
    ready: Callable[[HTTPServer], None],
    *,
    interval: float = POLL_INTERVAL_S,
    coalesce: float = COALESCE_S,
    keepalive: float = KEEPALIVE_S,
    timeout: float = REQUEST_TIMEOUT,
) -> None:
    """Serve `live` until shut down, its poller running beside the server.

    Bound first, so a port that can't be had is an OSError before anything
    runs; then the poller (`live.run`, every `interval` seconds), then
    `ready` with the bound server (its address, and `shutdown` to stop
    it). On the way out `live` stops (the poller and every stream end)
    before the server closes.
    """
    server = _Server((host, port), handler(coalesce, keepalive, timeout), live)
    poller = threading.Thread(target=live.run, args=(interval,), name="gregoreo-query-poller")
    try:
        poller.start()
        ready(server)
        server.serve_forever()
    finally:
        live.stop()
        poller.join()
        server.server_close()
