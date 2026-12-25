"""`gregoreo query`'s HTTP: the shard explorer's API and its live stream, read-only
(docs/adr/0031, 0032).

Routing and framing only. Every answer is a `LiveShard`'s
(query/application/live_shard.py), which builds it from the evidence contract
(query/application/evidence.py); this module turns a request target into a call
and the answer into bytes, and refuses what it can't route:

    GET /                                               the status page
    GET /checks/{name}                                  a check's page
    GET /checks?name=                                   the same, for "." and ".."
    GET /alerts/{check}/{group_key}/{opening_lsn}       an episode's page
    GET /alerts?check=&group_key=&opening_lsn=          the same, for "." and ".."
    GET /timeline?before=LSN                            the timeline's page below LSN
    GET /fragments/timeline?before=LSN                  an older page of the timeline
    GET /static/{name}[?v=VERSION]                      the page's static files
    GET /api/shard                                      what burns, what is broken
    GET /api/checks/{name}                              a check and its episodes
    GET /api/alerts/{check}/{group_key}/{opening_lsn}   an episode's evidence
    GET /api/timeline?before=LSN&limit=N                the shard's facts, newest first
    GET /api/series?check=&group_key=&opening_lsn=      an episode's chart
    GET /events[?after=ID]                              the live stream (SSE)

The pages are HTML built by query/application/fragments.py from the same answers
the API gives; this module only routes to them. Each HTML answer carries a
Content-Security-Policy that lets the page load only this server's own
files, run no inline script and connect nowhere else (`_CSP`): a label
that slipped past escaping would still run nothing. Static files are sent
with a year's `immutable` cache when asked by their current version
(`?v=`, static_files.py), so a new file is a new URL; asked without it,
or by another version (a page from before an upgrade), they are sent
`no-store`: the bytes served now, never cached as that version's.

A check named "." or "..": as a path segment, a browser resolves it away
before it asks (a dot segment, percent-encoded or not), so its pages are
also routed by query (`/checks?name=..`), which the page's links use for
those two names only. Options were refusing such names where a config is
loaded (an audit written before the refusal would still hold them, and
this process reads any audit) or this.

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
- 405 for any method but GET, with `Allow: GET`: any token, one http.server
  has no handler for (FOO, TRACE, CONNECT) included.
- And the standard library's own, before a route is reached, as JSON too:
  414 for a target past 64 KiB, 431 for too many or too long headers, 400
  for a request line or version it can't read, 505 for a version from 2.0
  up. So every answer is JSON with one of 200, 400, 404, 405, 414, 431 and
  505 (the pages, the static files and the stream aside, when they are 200;
  a page route's 404, and the check page's 400 for a malformed page
  number, are pages, with the way back).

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

The stream's framing (`sse_frame`), per the SSE spec: `event:` is `delta`,
`reset` or `reader` (the first of every stream: live_shard.py, `follow`),
`id:` the event's position, then the data, one `data:` line per
line of it (split at CR LF, CR or LF, which a client joins back with LF), a
blank line to end the event. A comment line (`: keepalive`) every 15 s of
quiet keeps proxies from timing the stream out and finds a client that went
away: its write fails and its thread ends.
"""

import json
import logging
import re
import socket
import socketserver
import sys
import threading
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from typing import override

from gregoreo.query.adapters.http.static_files import FILES, url
from gregoreo.query.application.alert_page import episode_page
from gregoreo.query.application.evidence import EvidenceAnswer, evidence
from gregoreo.query.application.fragments import (
    PAGE_ROWS,
    Assets,
    page_model,
    status_page,
    timeline_from,
    timeline_page,
)
from gregoreo.query.application.live_shard import (
    COALESCE_S,
    KEEPALIVE_S,
    POLL_INTERVAL_S,
    START,
    UNKNOWN,
    Event,
    LiveShard,
    Position,
    event_id,
    parse_event_id,
)
from gregoreo.query.application.marbles import decisions_of
from gregoreo.query.application.pages import check_page, wrong_address_page
from gregoreo.query.domain.shard_view import ShardView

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

# Only this server's own files, no inline script, no eval, no other host. The
# page's own behaviour is a script file (static/shard.js) and htmx runs with
# `allowEval: false` (fragments.py, `document`), so nothing here needs
# 'unsafe-eval': an injected `hx-on` or `js:` value would run nothing either.
# Options were an `hx-on` handler (htmx evaluates it: 'unsafe-eval' for the
# whole page, for three lines) or this file.
_CSP = (
    "default-src 'none'; script-src 'self'; style-src 'self';"
    " img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'none';"
    " frame-ancestors 'none'"
)
_PAGE_HEADERS = (("Content-Security-Policy", _CSP), ("X-Content-Type-Options", "nosniff"))
_YEAR = "public, max-age=31536000, immutable"
ASSETS = Assets(
    htmx=url("htmx.min.js"),
    sse=url("sse.js"),
    js=url("shard.js"),
    css=url("shard.css"),
    icon=url("favicon.svg"),
    icon_ico=url("favicon.ico"),
    mark=url("mark-dark.svg"),
    chart=url("chart.js"),
    zone=url("zone.js"),
)


@dataclass(frozen=True)
class Reply:
    """A whole answer: status, body and its content type, and extra headers."""

    status: int
    body: bytes
    content_type: str = _JSON
    headers: tuple[tuple[str, str], ...] = ()
    cache: str = "no-store"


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


_PAGES = ("series_page", "episodes_page", "facts_page")
"""The check page's paged lists, by their parameters (pages.py, `check_page`)."""
_PAGE = re.compile(r"[1-9][0-9]*")


def respond(
    live: LiveShard, method: str, target: str, last_event_id: str | None = None
) -> Reply | Stream:
    """The answer to `method target` (and the stream's `Last-Event-ID`): never
    raises for any target, see the module docstring for the refusals."""

    def _error(status: int, message: str, headers: tuple[tuple[str, str], ...] = ()) -> Reply:
        return _json({"error": message}, status, headers)

    def _html(text: str, status: int = 200) -> Reply:
        return Reply(status, text.encode(), _HTML, _PAGE_HEADERS)

    def _lsn(text: str, what: str) -> int:
        if not _DECIMAL.fullmatch(text):
            raise _BadRequest(
                f"{what} {text!r} is not an LSN (a decimal, no sign, no leading zero)"
            )
        return int(text)

    def _found(answer: object | None, what: str) -> Reply:
        return _error(404, f"the audit holds no {what} (yet)") if answer is None else _json(answer)

    def _page() -> Reply:
        """The status page, rendered at the position its stream then starts from."""
        model, reader, position = live.snapshot(
            lambda view: page_model(view, live.definition, live.newest())
        )
        return _html(status_page(model, reader, event_id(position), ASSETS))

    def _after() -> Position | None:
        """Where a stream starts. The header wins: it is what the browser sends on its
        own reconnect, past the page's `after`. An unreadable header gets a reset
        (UNKNOWN): the client holds something this process can't place, where a
        malformed `after` is the page's bug, a 400."""
        param, header = params.get("after"), last_event_id
        if header:
            position = parse_event_id(header)
            return UNKNOWN if position is None else position
        if param is None:
            return None
        if param == "":
            return START  # the id of an empty view: before the first entry
        position = parse_event_id(param)
        if position is None:
            raise _BadRequest(f"after {param!r} is not an event id (offset-index)")
        return position

    # The phases: the route's helpers (closures over `live` and the parsed
    # `params`), then the target parsed, then routed.

    def _only(*names: str) -> None:
        for name in params:
            if name not in names:
                taken = ", ".join(names) if names else "none"
                raise _BadRequest(f"parameter {name!r} is not taken here (taken: {taken})")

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

    def _required(name: str) -> str:
        if name not in params:
            raise _BadRequest(f"parameter {name!r} is required")
        return params[name]

    def _limit(text: str) -> int:
        if not _DECIMAL.fullmatch(text) or not 1 <= int(text) <= MAX_LIMIT:
            raise _BadRequest(f"limit {text!r} is not a number from 1 to {MAX_LIMIT}")
        return int(text)

    def _static(name: str, version: str | None) -> Reply:
        """A static file; cached for a year only as the version it is now."""
        found = FILES.get(name)
        if found is None:
            return _error(404, f"no static file {name!r}")
        cache = _YEAR if version == found.version else "no-store"
        return Reply(
            200, found.body, found.content_type, (("X-Content-Type-Options", "nosniff"),), cache
        )

    def _group_key(text: str) -> str:
        if not _GROUP_KEY.fullmatch(text):
            raise _BadRequest(f"group key {text!r} is not 16 lowercase hex digits")
        return text

    def _missing(what: str) -> Reply:
        """A page route's 404: a page with the way back (pages.py)."""
        return _html(
            wrong_address_page("not found", f"the audit holds no {what} (yet)", ASSETS), 404
        )

    def _check_page(name: str) -> Reply:
        # A malformed page number is a page's bad address, said as a page (the
        # other refusals of the route stay the API's JSON 400: no link a page
        # writes makes them).
        numbers = {p: params.get(p, "1") for p in _PAGES}
        if not all(_PAGE.fullmatch(n) for n in numbers.values()):
            said = "a page is a number from 1, with no sign and no leading zero"
            return _html(wrong_address_page("bad address", said, ASSETS), 400)
        found = live.check(name)
        if found is None:
            return _missing(f"check named {name!r}")
        # A number of any length is a page, past the end where no list reaches
        # it: 20 digits or more stand for 10**19 (a list that long holds
        # 5 * 10**20 rows), not int() of them, which refuses past 4300 digits.
        pages = {p: int(n) if len(n) < 20 else 10**19 for p, n in numbers.items()}
        owed, newest = live.owed_episodes(name), live.newest()
        page = check_page(found, ASSETS, newest=newest, owed=owed, pages=pages)
        if page is None:
            return _missing(f"such page in the lists of check {name!r}")
        return _html(page)

    def _timeline_page(before: str) -> Reply:
        # The pages' own links (a banner's, a card's) write `before`, so a
        # malformed one is a page's bad address, said as a page, as a check
        # page's bad page number is; a missing one stays the API's JSON 400.
        try:
            lsn = _lsn(before, "before")
        except _BadRequest as refusal:
            return _html(wrong_address_page("bad address", str(refusal), ASSETS), 400)
        return _html(timeline_from(live.timeline(lsn, PAGE_ROWS), lsn, ASSETS, live.newest()))

    def _episode_page(name: str, key: str, opened: str) -> Reply:
        key, lsn = _group_key(key), _lsn(opened, "opening LSN")

        def _read(view: ShardView) -> tuple[EvidenceAnswer | None, set[int]]:
            """The episode explained, and the LSNs of its alert's decisions that are
            owed, its other episodes' too (the marble diagram shows those)."""
            owed = {
                decision
                for episode in view.episodes(name)
                if episode.group_key == key
                for decision in view.owed_decisions(episode)
            }
            return evidence(view, name, key, lsn, live.definition), owed

        # One state of the view for all three. A fact folded between two reads would
        # make them differ: an alert with no delivery and nothing owed would read
        # "nobody". The position is where an open episode's page listens for newer
        # facts from, so none is lost (the page silently stale) or sent again.
        (found, owed), _, position = live.snapshot(_read)
        if found is None:
            return _missing(f"episode {name}/{key}/{lsn}")
        chart = live.chart(found)
        # The series' other decisions, for the marble diagram's neighbours (a
        # flapping series' last OK sample is the closing of the episode before):
        # from the check's answer, read after the episode's, so it holds them.
        checked = live.check(name)
        decisions = decisions_of(checked, key) if checked is not None else {}
        return _html(
            episode_page(
                found,
                chart,
                ASSETS,
                decisions=decisions,
                owed=owed,
                newest=live.newest(),
                lead=live.lead_in(found, chart),
                stream=event_id(position),
            )
        )

    if method != "GET":
        return _error(405, f"{method} is not served: the API is read-only", (("Allow", "GET"),))
    try:
        # The target's path segments and query parameters, each decoded.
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
        # The route.
        match segments:
            case [""]:
                _only()
                return _page()
            case ["checks", name]:
                _only(*_PAGES)
                return _check_page(name)
            case ["checks"]:
                _only("name", *_PAGES)
                return _check_page(_required("name"))
            case ["alerts", name, key, opened]:
                _only()
                return _episode_page(name, key, opened)
            case ["alerts"]:
                _only("check", "group_key", "opening_lsn")
                return _episode_page(
                    _required("check"),
                    _required("group_key"),
                    _required("opening_lsn"),
                )
            case ["timeline"]:
                _only("before")
                return _timeline_page(_required("before"))
            case ["fragments", "timeline"]:
                _only("before")
                before = _lsn(_required("before"), "before")
                return _html(timeline_page(live.timeline(before, PAGE_ROWS), before))
            case ["static", name]:
                _only("v")
                return _static(name, params.get("v"))
            case ["api", "shard"]:
                _only()
                return _json(live.shard())
            case ["api", "checks", name]:
                _only()
                return _found(live.check(name), f"check named {name!r}")
            case ["api", "alerts", name, key, opened]:
                _only()
                key, lsn = _group_key(key), _lsn(opened, "opening LSN")
                return _found(live.alert(name, key, lsn), f"episode {name}/{key}/{lsn}")
            case ["api", "timeline"]:
                _only("before", "limit")
                given = params.get("before")
                limit = _limit(params.get("limit", str(DEFAULT_LIMIT)))
                return _json(live.timeline(None if given is None else _lsn(given, "before"), limit))
            case ["api", "series"]:
                _only("check", "group_key", "opening_lsn")
                name = _required("check")
                key = _group_key(_required("group_key"))
                lsn = _lsn(_required("opening_lsn"), "opening LSN")
                return _found(live.series(name, key, lsn), f"episode {name}/{key}/{lsn}")
            case ["events"]:
                _only("after")
                return Stream(_after())
            # A real default, not an arm after exhaustive cases: a path is any
            # list of strings, and every one not routed above is a 404.
            case _:
                return _error(404, "no such route")
    except _BadRequest as refusal:
        return _error(400, str(refusal))


_LINE_BREAK = re.compile(r"\r\n|\r|\n")


def sse_frame(event: Event | None) -> bytes:
    """An event as SSE writes it, or a keepalive comment for None."""
    if event is None:
        return b": keepalive\n\n"
    lines = [f"event: {event.kind}", f"id: {event.id}"]
    lines += [f"data: {line}" for line in _LINE_BREAK.split(event.data)]
    return ("\n".join(lines) + "\n\n").encode()


def handler(
    live: LiveShard, coalesce: float, keepalive: float, timeout: float
) -> type[BaseHTTPRequestHandler]:
    """The request handler, over `live`: read from this closure, as ingest's
    handler reads its store, not from the server (typed as socketserver's
    base, it does not know a `live`)."""

    class Handler(BaseHTTPRequestHandler):
        def answer(self, method: str) -> None:
            reply = respond(live, method, self.path, self.headers.get("Last-Event-ID"))
            if isinstance(reply, Stream):
                self.stream(reply.after)
                return
            self.send_response(reply.status)
            self.send_header("Content-Type", reply.content_type)
            self.send_header("Content-Length", str(len(reply.body)))
            self.send_header("Cache-Control", reply.cache)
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
                live.follow(
                    after,
                    lambda event: write(sse_frame(event)),
                    coalesce=coalesce,
                    keepalive=keepalive,
                )
            except ConnectionError, TimeoutError:
                pass  # the client went away, or stopped reading: its thread ends here

        def __getattr__(self, name: str) -> Callable[[], None]:
            # http.server dispatches a request by looking up `do_<METHOD>`, and
            # answers its own 501 page when there is none. Every method is
            # routed to `respond` instead, which answers 405 JSON for any but
            # GET: FOO and TRACE as POST. Options were a `do_` per known
            # method (an unknown one still got the 501 page) or this lookup,
            # which only names starting with `do_` reach.
            if name.startswith("do_"):
                return lambda: self.answer(name.removeprefix("do_"))
            raise AttributeError(name)

        @override
        def send_error(
            self, code: int, message: str | None = None, explain: str | None = None
        ) -> None:
            """The standard library's own refusals, before a request reaches a
            route (a target past 64 KiB: 414; too many or too long headers:
            431; a bad request line or version: 400; a version from 2.0 up:
            505), as JSON `{"error"}` like every other answer, not its HTML."""
            # `explain` (http.server's longer text for its HTML page) is not
            # used: the JSON answer carries `message` only. It keeps the
            # base's name, since a caller may pass it by keyword and a renamed
            # parameter answers that with a TypeError, so the leading
            # underscore that marks an unused parameter elsewhere cannot mark
            # it. Deleted instead, which says "unused on purpose" to a reader
            # and to the dead-code gate alike.
            del explain
            self.close_connection = True
            # Every refusal goes out with a status line. Only a real HTTP/0.9
            # request, a GET, keeps HTTP/0.9's bare body: its route answers
            # it (`answer`), never this refusal of the standard library's
            # (a target past 64 KiB aside, which is refused here too). What the
            # standard library leaves in request_version when it refuses a
            # line is its own, and it changed between patch versions:
            # CPython 3.14.5 left HTTP/0.9 for `BAD /` (a bare body), 3.14.11
            # clears it first (a status line). Options were guessing from the
            # line's words which refusals a client could read as HTTP/0.9
            # (two counts of the words, which TAB and NBSP each split one way
            # only, and still at the patch version's mercy) or this: the
            # answer is gregoreo's, the same bytes on every Python. Cost
            # accepted: a refused HTTP/0.9 client reads a status line before
            # its JSON body.
            self.request_version = "HTTP/1.0"
            body = _json({"error": message or HTTPStatus(code).phrase}).body
            self.send_response(code, message)
            self.send_header("Content-Type", _JSON)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        @override
        def log_message(self, format: str, *args: object) -> None:
            pass  # a line per request is noise; the answers say what went wrong

    Handler.timeout = timeout
    return Handler


class _Server(ThreadingHTTPServer):
    # Daemon threads: a stream ends when `live` stops (serve_query's exit), a
    # JSON answer when it is written; nothing is left to drain, unlike the
    # gateway's answers to writes, so no join.
    daemon_threads = True
    request_queue_size = 64

    @override
    def server_bind(self) -> None:
        # No reverse DNS for server_name (the gateway's GatewayServer says why).
        socketserver.TCPServer.server_bind(self)

    @override
    def handle_error(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: object
    ) -> None:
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
    server = _Server((host, port), handler(live, coalesce, keepalive, timeout))
    poller = threading.Thread(target=live.run, args=(interval,), name="gregoreo-query-poller")
    try:
        poller.start()
        ready(server)
        server.serve_forever()
    finally:
        live.stop()
        poller.join()
        server.server_close()
