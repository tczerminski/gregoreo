"""`ingest`'s one loop, on the process's one thread: it serves the port and compacts.

A round serves one frame of each client of the port that has sent one, then makes one
step of the compaction. A frame is judged, written to the log (the store syncs it) and
answered before the next one is read.

Why one frame at a time, and not the frames of many clients merged into shared syncs by a
thread of their own: the merge is faster with many clients, and costs a queue, a hand-over
of every answer and a second path for the port's STATUS. Python here is the reference,
written to be followed (ADR 0022, ADR 0072): one straight path from the socket to the
answer. The price: a sync per frame that writes, more bytes in the log with many small
frames, and a slow frame holds up every other client.
"""

import contextlib
import logging
import os
import selectors
from collections.abc import Callable, Iterator
from typing import NoReturn

from gregoreo.ingest.adapters.port.port_server import PortServer
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.infrastructure.compactor import Compactor

logger = logging.getLogger(__name__)

# The longest wait for a client or a build's output: how late a stop, a build's
# timeout or a retry's delay may be noticed.
_IDLE_WAIT_S = 0.5


def exit_process() -> NoReturn:  # pragma: no cover (it would end the test run)
    """Exit at once with EX_SOFTWARE (70), so the supervisor restarts `ingest`.

    `os._exit`, not `sys.exit`: no cleanup runs, so none can hang on the disk
    that failed, nor touch a store whose memory is no longer trusted."""
    os._exit(70)


@contextlib.contextmanager
def log_failure_exits(fail_stop: Callable[[], NoReturn]) -> Iterator[None]:
    """Fail-stop: an error of what runs inside, a write to the log, ends the process.

    Bad samples are refused one by one and never raise, so what a frame of the
    port or a step of a compaction raises is the log failing (or a bug). A write
    spans several records, each synced before the next: some may be durable and applied and
    the rest not, so memory is half applied, and only recovery from the WAL
    makes it whole again. Carrying on
    was rejected: a store that answers from such memory can decide alerts on
    data the WAL doesn't have.

    At once: one critical line, then the exit. No answer, no `close()`, no word
    to the clients that wait. The other option, a tidy exit with a word to each
    of them, has steps that can hang on the very disk that failed, and then the
    supervisor sees a process that runs. The cost: a client sees a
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


def serve(
    store: TimeSeriesStore,
    port_server: PortServer,
    ready: Callable[[Callable[[], None]], None] | None = None,
    *,
    fail_stop: Callable[[], NoReturn] = exit_process,
    compactor: Compactor | None = None,
) -> None:
    """Serve the port until told to stop, then close the port, the compactor and the store.

    `ready` is called once, before the first wait, with the function that stops the
    loop after the round in hand. It only sets a flag, so it is safe in a signal
    handler, and harmless twice.

    `fail_stop` ends the process when the log fails, and nothing is closed then
    (`log_failure_exits`). A test's raises instead.

    `compactor`: None compacts nothing, as for a store on a MemoryMedium, whose
    segments no child process could read by path."""
    stopping = False

    def stop() -> None:
        nonlocal stopping
        stopping = True

    if ready is not None:
        ready(stop)
    with selectors.DefaultSelector() as selector:
        port_server.register(selector)
        while not stopping:
            # A build's output is waited for beside the clients. Without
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
            # One context for the round. After a failure no other client's frame may
            # be taken, as it would be judged from half-applied memory: `fail_stop`
            # sees to that, as it never returns.
            with log_failure_exits(fail_stop):
                for key, mask in found:
                    # The rest of what the selector watches is the port's.
                    if key.fileobj is not output:
                        port_server.serve(key, mask)
            # At most one step, so a frame that waits goes before the next.
            if compactor is not None:
                with log_failure_exits(fail_stop):
                    compactor.step()
    # The store last: the port and the compactor both hold it.
    port_server.close()
    if compactor is not None:
        compactor.close()
    store.close()
