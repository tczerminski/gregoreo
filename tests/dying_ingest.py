"""`python -m tests.dying_ingest whole|half N --config ...`: a real `ingest` that is killed at
the N-th system call which changes a file of the log, before the call, or halfway through it
if it is a write.

Only the process itself knows that moment, and a signal from outside lands where the machine
lets it. All else is `python -m gregoreo ingest` (tests/ingest_process.py, `ingest_over`). It
goes on, and serves, if it makes fewer calls. SIGABRT has it say where each thread is.
"""

import faulthandler
import os
import signal
import sys
from typing import override

from gregoreo.facts.infrastructure.disk_medium import FileOps
from tests.ingest_process import ingest_over


class Dying(FileOps):
    def __init__(self, moment: str, last: int) -> None:
        self._half = moment == "half"
        self._left = last

    def _call(self) -> bool:
        """Whether this is the call it dies at; dead already, unless it is cut in half."""
        self._left -= 1
        if self._left == 0 and not self._half:
            self._die()
        return self._left == 0

    def _die(self) -> None:
        os.kill(os.getpid(), signal.SIGKILL)

    @override
    def write(self, fd: int, data: bytes) -> int:
        if self._call():
            super().write(fd, data[: len(data) // 2])
            self._die()
        return super().write(fd, data)

    @override
    def fsync(self, fd: int) -> None:
        if self._call():
            self._die()
        super().fsync(fd)

    @override
    def truncate(self, fd: int, size: int) -> None:
        if self._call():
            self._die()
        super().truncate(fd, size)

    @override
    def unlink(self, path: str | os.PathLike[str]) -> None:
        if self._call():
            self._die()
        super().unlink(path)


if __name__ == "__main__":
    moment, last, *arguments = sys.argv[1:]
    assert moment in ("whole", "half")
    faulthandler.enable()
    ingest_over(Dying(moment, int(last)), arguments)
