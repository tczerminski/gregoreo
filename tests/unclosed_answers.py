"""For the tests of a poll: a server that is not ready yet, and what the poll left open.

An HTTPError owns the answer it was raised for: its socket, and a body that
warns when it is freed unclosed. A poll that catches one and forgets it leaves
both to the deallocator. No exception can leave a deallocator, so pytest
reports the ResourceWarning later, against whichever test runs then, or at the
end of the session, after every test has passed.
"""

import gc
import threading
import warnings
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import override


@contextmanager
def server_answering(*codes: int | None) -> Iterator[HTTPServer]:
    """A local server that answers each GET with the next of `codes`, the last one for ever.

    None closes the connection without an answer, as a server still starting may."""
    left = list(codes)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            code = left.pop(0) if len(left) > 1 else left[0]
            if code is None:
                return
            self.send_response(code)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        @override
        def log_message(self, *args: object) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    serving = threading.Thread(target=server.serve_forever, daemon=True)
    serving.start()
    try:
        yield server
    finally:
        server.shutdown()
        serving.join(5)
        server.server_close()


def left_open(work: Callable[[], object]) -> list[str]:
    """Run `work`; the ResourceWarnings of what it left open, freed at once or by the collector.

    The collection before `work` is outside the recording, so an earlier
    test's garbage is not counted here."""
    gc.collect()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        work()
        gc.collect()
    return [str(w.message) for w in caught if issubclass(w.category, ResourceWarning)]
