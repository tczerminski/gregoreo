"""The gateway's composition root: `python -m gregoreo gateway --socket PATH
[--host 127.0.0.1] [--port 8428]` (docs/adr/0080).

It wires `IngestStream` to its two sides: the port of the `ingest` that listens at `PATH`,
through the socket client in facts, and HTTP on HOST:PORT. Not in `gregoreo/__main__.py`, for the reasons
gregoreo/deliver/compose.py gives for its own: the launcher is over 600 lines already, and
this wiring is the gateway's.

It starts whether `ingest` runs or not, and finds it again whenever it comes back. Options
were to refuse a start without one (then the two have an order to start in, and a restart
of both can fail) or this. Cost: a wrong PATH is not seen at the start, but as a 503 with
the reason at the first request.

One line on stderr once bound, `gregoreo listening on HOST:PORT`, as `query` prints.
Exit codes:
- 0 after SIGTERM or SIGINT: the request in hand is answered first.
- 2 for an address it cannot have, with one line on stderr.
- 1, with Python's traceback, for anything else: a bug.
"""

import contextlib
import signal
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from gregoreo.facts.infrastructure.port_connection import connect
from gregoreo.gateway.adapters.http.http_gateway import GatewayServer, serve
from gregoreo.gateway.application.ingest_stream import IngestStream

EXIT_USAGE = 2

# Seconds `ingest` has for one frame, from the start of its send to its acknowledgement.
#
# A frame is a sync at least and the checks of its samples, which take milliseconds; a
# disk that is busy may take seconds. Shorter would give up a frame that is being written,
# and its request would come again on top. Longer holds up every other sender for as long
# with an `ingest` that hangs. What would change it: a disk on which a sync takes longer.
ACKNOWLEDGEMENT_TIMEOUT = 10.0


def run(socket: Path, host: str, port: int, on_signal: Callable[[int, Any], object]) -> int:
    """Serve HTTP until a signal; the exit code. `on_signal` installs the SIGTERM and SIGINT
    handlers, as for `main`."""
    bound = False

    def ready(server: GatewayServer) -> None:
        nonlocal bound
        bound = True

        # Only a flag is set, so a request in hand is settled and answered.
        def stop(_number: int, _frame: object) -> None:
            server.stop()

        # Before the line is printed: whoever reads it may send a signal at once.
        for number in (signal.SIGTERM, signal.SIGINT):
            on_signal(number, stop)
        # !s: typeshed allows a bytes host; an AF_INET server's is a str.
        its_host, its_port = server.server_address[:2]
        print(f"gregoreo listening on {its_host!s}:{its_port}", file=sys.stderr, flush=True)

    with contextlib.closing(
        IngestStream(lambda: connect(socket, ACKNOWLEDGEMENT_TIMEOUT))
    ) as stream:
        try:
            serve(stream, host, port, ready)
        except (OSError, OverflowError) as error:  # the second for a port over 65535 or below 0
            if bound:  # not about the address any more: a bug, which keeps its traceback
                raise
            reason = error.strerror if isinstance(error, OSError) else error
            print(f"cannot listen on {host}:{port}: {reason}", file=sys.stderr)
            return EXIT_USAGE
    return 0
