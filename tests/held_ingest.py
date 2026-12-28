"""`python -m tests.held_ingest TEXT N --config ...`: a real `ingest` that stands still just before
the N-th write that has TEXT in it, until it gets a SIGCONT.

It is in the middle of its work for as long as a test wants, which no bundle is that a test can
afford, and at the same place each time. All else is `python -m gregoreo ingest`
(tests/ingest_process.py, `ingest_over`).
"""

import os
import signal
import sys
from typing import override

from gregoreo.facts.infrastructure.disk_medium import FileOps
from tests.ingest_process import ingest_over


class Held(FileOps):
    def __init__(self, text: str, nth: int) -> None:
        self._text, self._left = text.encode(), nth

    @override
    def write(self, fd: int, data: bytes) -> int:
        if self._text in data:
            self._left -= 1
            if self._left == 0:
                os.kill(os.getpid(), signal.SIGSTOP)
        return super().write(fd, data)


if __name__ == "__main__":
    text, nth, *arguments = sys.argv[1:]
    ingest_over(Held(text, int(nth)), arguments)
