"""`python -m tests.dying_deliver before|after N deliver ...`: a real `deliver` that is killed
at its journal's N-th line, before a byte of it is written or once it is synced.

Only the process itself knows that moment. Nothing outside it can hold a write to a file, and
a FIFO is no journal, as it cannot be sought in. So the composition root gets a `Journal` that
sends SIGKILL to its own process there. All else is `python -m gregoreo deliver`.
"""

import os
import signal
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import override
from unittest import mock

from gregoreo.__main__ import main
from gregoreo.deliver import compose
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.facts.domain.delivery import Receipt
from gregoreo.facts.domain.owed import AuditedNotification


def dying(moment: str, line: int) -> type[Journal]:
    class Dying(Journal):
        def __init__(self, path: Path) -> None:
            super().__init__(path)
            self._lines = 0

        @override
        def notify(
            self, notification: AuditedNotification, position: AuditPosition
        ) -> Sequence[Receipt]:
            self._lines += 1
            if (moment, self._lines) == ("before", line):
                os.kill(os.getpid(), signal.SIGKILL)
            receipts = super().notify(notification, position)
            if (moment, self._lines) == ("after", line):
                os.kill(os.getpid(), signal.SIGKILL)
            return receipts

    return Dying


if __name__ == "__main__":
    moment, line, *arguments = sys.argv[1:]
    assert moment in ("before", "after")
    with mock.patch.object(compose, "Journal", dying(moment, int(line))):
        sys.exit(main(arguments))
