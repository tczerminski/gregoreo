"""A tiny `/metrics` server in the test process, whose values the test controls.

What it serves, in Prometheus' text format:
- `gregoreo_it_scrapes_total`: a counter that grows by exactly 1 per scrape,
  starting at 1. It is the oracle that needs no sender API: in the WAL, its
  values must be consecutive integers at strictly increasing timestamps, so
  a missing sample is a gap and a duplicate is a repeat.
- `up_test`: always 1.
- `gregoreo_it_gauge`: whatever the test last set (`target.gauge = 5.0`).

Why in the test process and not a container (an exporter image): the test
sets the gauge and reads the scrape count directly, with no API between, and
there is one image fewer to pin. One target per test and per sender: two
senders scraping one target would each see every other counter value.
"""

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import override

COUNTER = "gregoreo_it_scrapes_total"
GAUGE = "gregoreo_it_gauge"


class MetricsTarget:
    """Serves `/metrics` on 0.0.0.0 (containers reach it through the host) on a free port."""

    def __init__(self) -> None:
        self.gauge = 0.0
        self.scrapes = 0
        self._lock = threading.Lock()
        target = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802 (http.server's name)
                if self.path.split("?")[0] != "/metrics":
                    self.send_error(404)
                    return
                with target._lock:
                    target.scrapes += 1
                    body = (
                        f"# TYPE {COUNTER} counter\n"
                        f"{COUNTER} {target.scrapes}\n"
                        "# TYPE up_test gauge\n"
                        "up_test 1\n"
                        f"# TYPE {GAUGE} gauge\n"
                        f"{GAUGE} {target.gauge!r}\n"
                    ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            @override
            def log_message(self, *args: object) -> None:
                pass

        self._server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)  # noqa: S104 (the scraping container reaches it through the host gateway)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(5)
