"""Ingestion over HTTP: Prometheus' text format, one request = one group commit.

`POST /api/v1/import/prometheus` takes lines `name{label="value",...} value
[timestamp_ms]`, the import format VictoriaMetrics accepts at the same path,
so a client (or a benchmark) can send the same request to either. The whole
body is one `append_batch`: one WAL record per 64 KiB, one sync per record,
checks run before the response is sent. 204 when every sample was written;
400 with the reasons when some were rejected (the rest are written, as
Prometheus does).

Why this format and not another (ADR 0015):
- Prometheus remote write (protobuf + snappy) is what Prometheus and
  vmagent send, but needs two libraries; gregoreo has no runtime
  dependencies, and that is worth keeping for now.
- JSON would be easy to parse but is gregoreo's own invention, which no
  existing client speaks.
- The text format is what every exporter already produces, it's trivial to
  write by hand (curl), and VictoriaMetrics accepts it unchanged.

What it isn't, yet: no auth, no gzip, no OpenMetrics extras (exemplars,
`# EOF`), no HELP/TYPE (comments are skipped). One request at a time
(`HTTPServer`, not threaded): the store is single-writer, and serializing
requests here is simpler than a lock around it.

A sample without a timestamp gets the time of the request, in milliseconds,
as VictoriaMetrics does. A parsed label set is cached by its text: a scrape
repeats the same series every time, and parsing labels is most of the work.
"""

import re
import socketserver
import time
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, HTTPServer

from gregoreo.application import TimeSeriesStore

PATH = "/api/v1/import/prometheus"
_PAIR = re.compile(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*"((?:[^"\\]|\\.)*)"\s*,?')
_ESCAPES = {"\\\\": "\\", '\\"': '"', "\\n": "\n"}
_ESCAPE = re.compile(r"\\[\\\"n]")


def _unescape(value: str) -> str:
    return _ESCAPE.sub(lambda m: _ESCAPES[m.group()], value) if "\\" in value else value


class TextParser:
    """Prometheus text lines -> (labels, timestamp ms, value)."""

    def __init__(self, max_cached: int = 1_000_000) -> None:
        self._labels: dict[str, dict[str, str]] = {}
        self._max = max_cached

    def _parse_labels(self, head: str) -> dict[str, str]:
        name, brace, rest = head.partition("{")
        labels = {"__name__": name.strip()}
        if brace:
            if not rest.endswith("}"):
                raise ValueError(f"unterminated labels: {head!r}")
            body, pos = rest[:-1], 0
            while pos < len(body):
                m = _PAIR.match(body, pos)
                if m is None:
                    raise ValueError(f"bad labels: {head!r}")
                labels[m.group(1)] = _unescape(m.group(2))
                pos = m.end()
        if not labels["__name__"]:
            raise ValueError(f"no metric name: {head!r}")
        return labels

    def parse(
        self, body: str, now_ms: int
    ) -> tuple[list[tuple[dict[str, str], int, float]], list[str]]:
        """Samples, and a message per line that could not be parsed."""
        samples, errors = [], []
        cache = self._labels
        for number, line in enumerate(body.splitlines(), 1):
            line = line.strip()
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
                    labels = self._parse_labels(head)
                    if len(cache) < self._max:
                        cache[head] = labels
                ts = int(fields[1]) if len(fields) == 2 else now_ms
                samples.append((labels, ts, float(fields[0])))
            except ValueError as e:
                errors.append(f"line {number}: {e}")
        return samples, errors


def handler(store: TimeSeriesStore) -> type[BaseHTTPRequestHandler]:
    """A request handler bound to one store."""
    parser = TextParser()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 (http.server's name)
            if self.path == "/health":
                self._reply(200, b"OK")
            else:
                self._reply(404, b"not found\n")

        def do_POST(self) -> None:  # noqa: N802
            if self.path.split("?", 1)[0] != PATH:
                self._reply(404, b"not found\n")
                return
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length).decode("utf-8", errors="replace")
            samples, errors = parser.parse(body, time.time_ns() // 1_000_000)
            result = store.append_batch(samples)
            errors += [f"sample {i}: {e}" for i, e in result.rejected]
            if errors:
                self._reply(400, ("\n".join(errors) + "\n").encode())
            else:
                self._reply(204, b"")

        def _reply(self, status: int, body: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def log_message(self, *args) -> None:
            pass

    return Handler


class _Server(HTTPServer):
    def server_bind(self) -> None:
        # HTTPServer.server_bind resolves the host's FQDN (reverse DNS) only to
        # fill server_name, which nothing here reads. On macOS that lookup can
        # take seconds: GitHub's macOS runner hung a test on it. Bind as plain
        # TCP and name the server after the address it was given.
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name, self.server_port = str(host), int(port)


def serve(
    store: TimeSeriesStore,
    host: str = "127.0.0.1",
    port: int = 8428,
    ready: Callable[[HTTPServer], None] | None = None,
) -> None:
    """Serve ingestion until interrupted. Port 8428 is VictoriaMetrics' default, on purpose."""
    with _Server((host, port), handler(store)) as server:
        if ready is not None:
            ready(server)
        server.serve_forever()
