"""Work on another thread whose failure, or whose silence, fails the test."""

import threading
from collections.abc import Callable
from concurrent.futures import Future


def in_background[**P, T](work: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs) -> Future[T]:
    """`work` on a thread of its own, started now; ask the future for its answer
    with a timeout: it raises what `work` raised, or TimeoutError.

    Why not a ThreadPoolExecutor: its `with` block waits for its threads with no
    limit, and so does the interpreter's exit even after `shutdown(wait=False)`,
    so work that never returns would hang the run after `result(timeout)` had
    already raised. A daemon thread is waited for by neither. The cost: a worker
    that timed out is not stopped. It runs on beside the tests that follow until
    it returns, or until the process ends and cuts it without its `finally`.
    """
    future: Future[T] = Future()

    def run() -> None:
        try:
            future.set_result(work(*args, **kwargs))
        except BaseException as error:  # noqa: BLE001 (raised again by the future's `result`)
            future.set_exception(error)

    threading.Thread(target=run, daemon=True).start()
    return future
