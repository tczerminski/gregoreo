"""`ingest`'s loop (`serve`) on a thread of a test's own, the clients of its port, and a
compaction whose steps are the test's."""

import contextlib
import socket
import threading
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, NoReturn

from gregoreo.ingest.adapters.port.port_server import PortServer, listen
from gregoreo.ingest.adapters.port.serving import serve
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure import compactor
from tests.background import in_background
from tests.port_client import PortClient, socket_directory
from tests.serving import WAIT, Exited


class Compaction:
    """What the loop sees of a Compactor; `on_step` is the test's."""

    def __init__(self, on_step: Callable[[], None]) -> None:
        self.state = compactor.Compactor.State.IDLE
        self.output: int | None = None
        self.step = on_step
        self.closes = 0

    def waits_on(self) -> int | None:
        return self.output

    def close(self) -> None:
        self.closes += 1


class Serving:
    """A running `serve`. `stop` is the one it gave `ready`; `fail_stops` counts how often
    it ended the process, which here unwinds it (`Exited`)."""

    def __init__(self, store: TimeSeriesStore, path: Path, **options: Any) -> None:
        self.fail_stops = 0
        self._path = path
        self._clients: list[PortClient] = []
        self._death_expected = False
        self._port = PortServer(store, listen(path))
        started = threading.Event()

        def ready(stop: Any) -> None:
            self.stop = stop
            started.set()

        def fail_stop() -> NoReturn:
            self.fail_stops += 1
            self._port.close()  # as the end of the process would: its clients hear the end
            raise Exited

        self._serving = in_background(
            serve, store, self._port, ready, fail_stop=fail_stop, **options
        )
        self._serving.add_done_callback(lambda _: started.set())
        assert started.wait(WAIT), "serve was never ready"
        if not hasattr(self, "stop"):
            self._serving.result(0)  # raises what stopped it
            raise AssertionError("serve returned before it was ready")

    def client(self) -> PortClient:
        """A client of the port, closed with this at the latest. The kernel completes its
        connection, and takes what it sends, whether or not the loop is busy."""
        self._clients.append(PortClient.connected(self._path, timeout=WAIT))
        return self._clients[-1]

    def death(self) -> BaseException:
        """What ended the loop, which must not have returned."""
        self._death_expected = True
        error = self._serving.exception(WAIT)
        assert error is not None, "serve returned"
        return error

    def end(self) -> None:
        """Stop it, and see it return cleanly, unless the test asked for its `death`."""
        try:
            self.stop()
            # An idle loop looks for a stop every half second, and at once when a client
            # comes. Refused if it saw the stop first.
            with socket.socket(socket.AF_UNIX) as waking, contextlib.suppress(ConnectionError):
                waking.connect(str(self._path))
            error = self._serving.exception(WAIT)
            if error is not None and not self._death_expected:
                raise error
        finally:
            for client in self._clients:
                client.close()
            self._port.close()


@contextlib.contextmanager
def serving_port(store: TimeSeriesStore, **options: Any) -> Iterator[Serving]:
    """`serve` over `store` until the end of the block."""
    with socket_directory() as directory:
        serving = Serving(store, directory / "port", **options)
        try:
            yield serving
        finally:
            serving.end()
