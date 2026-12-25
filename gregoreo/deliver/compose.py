"""`deliver`'s composition root: `python -m gregoreo deliver --data DIR --journal FILE
--socket PATH` (docs/adr/0065, docs/adr/0083).

It wires the use case to its adapters: the audit in `DIR`, followed
read-only (`FollowedAudit` over facts' `AuditFollower`), into the journal
at `FILE` (`Journal`), with reports to the `ingest` that listens at `PATH`
(`PortReports`), and polls every 200 ms until SIGTERM or SIGINT.

It starts whether `ingest` runs or not, as the gateway does, and reports once it is
there. Cost: a wrong PATH where nothing is yet is not seen at the start, but on
`/status`, as notifications that stay owed.

Why a module of its own, and not in `gregoreo/__main__.py` (which calls
`run`): the launcher is near the 600-line limit, and `deliver`'s wiring is
`deliver`'s. Not in `gregoreo/deliver/__init__.py`, which importing any of
`deliver`'s modules executes (the domain's included, which must stay
pure), and not a `gregoreo/deliver/__main__.py`, which would be a second
way to start the process.

Exit codes, one line on stderr for each but 0:
- 0 after SIGTERM or SIGINT.
- 2 for unusable arguments: a `--data` that is missing, not a directory or
  not ours to read, or a journal that can't be opened (its directory missing, a directory, no
  permission), as `query` refuses its `--data`; a `--socket` that is too long for one, or
  something else than a socket.
- 65 when audit.log can't be followed (damage), after all before it is told and
  reported: restarting can't repair it.
- 70 when the journal fails while running (a write, a sync, receipts that no report can
  hold): fail-stop,
  after a report of what went out and of the failure, and the next start goes on from the
  oldest owed. When `ingest` ends the stream because of a frame, which is a bug. Also for any
  other OSError opening `--data` (EIO), as for `query`.
"""

import errno
import os
import signal
import sys
import threading
import time
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from typing import Any

from gregoreo.deliver.adapters.audit.followed_audit import FollowedAudit
from gregoreo.deliver.adapters.journal.journal import Journal
from gregoreo.deliver.adapters.port.reports import PortReports
from gregoreo.deliver.application.deliverer import AuditDamaged, Deliverer
from gregoreo.deliver.application.ports import Blamed
from gregoreo.facts.infrastructure.audit_follower import AuditFollower
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.port_connection import connect
from gregoreo.facts.infrastructure.segments import base_of

EXIT_USAGE = 2
EXIT_CORRUPTED = 65  # sysexits.h EX_DATAERR, as `ingest` and `explain` exit on damage
EXIT_SOFTWARE = 70  # as `ingest`'s fail-stop: a supervisor restarts it
POLL_SECONDS = 0.2  # the 200 ms `query` follows the audit at
# Seconds `ingest` has for one frame, from the start of its send to its acknowledgement: the
# gateway's number, for the gateway's reasons (gregoreo/gateway/compose.py). While it runs
# nothing else does, so a stop asked during a try waits for that try and for the last one,
# 20 s at most, and so does the end after a journal that failed, for its two frames.
ACKNOWLEDGEMENT_TIMEOUT = 10.0
MAX_SOCKET_PATH = 107  # bytes of a Unix socket's path on Linux, without the final NUL
# What an OSError opening `--data` says about it, as `query` reads it: the
# twin of `gregoreo/__main__.py`'s `_USAGE` (nothing imports the launcher,
# tests/test_architecture.py rule 2; a shared module is due when a third
# process needs the set). These mean the path can't work as given: 2, which
# the operator must fix. Any other (EIO) is a failing disk: 70, so a
# supervisor restarts rather than reading it as an operator's error, and
# the same EIO one poll later is 70 too.
USAGE = frozenset({errno.ENOENT, errno.ENOTDIR, errno.EACCES, errno.EPERM, errno.EROFS})


def run(data: Path, journal: Path, socket: Path, on_signal: Callable[[int, Any], object]) -> int:
    """Journal what the audit in `data` says is owed into `journal`, and report it at `socket`,
    until a signal; the exit code.

    `on_signal` installs the SIGTERM and SIGINT handlers, as for `main`.
    """

    def refused(line: str, code: int) -> int:
        print(line, file=sys.stderr)
        return code

    def reason(error: OSError) -> str:
        # The same text `gregoreo/__main__.py`'s `_reason` gives for `ingest`
        # and `query`, so every process words a refusal alike. Its twin, not
        # an import: nothing imports the launcher (tests/test_architecture.py,
        # rule 2), and a shared module for two lines would be a module both
        # import for a format neither owns.
        text = error.strerror or str(error)
        return text if error.filename is None else f"{text}: {error.filename}"

    with ExitStack() as opened:
        # The data directory first, the journal after it: a refused data
        # directory leaves no journal behind (a start that changes nothing).
        try:
            medium = opened.enter_context(DiskMedium(data, base_of, read_only=True))
        except OSError as error:
            code = EXIT_USAGE if error.errno in USAGE else EXIT_SOFTWARE
            return refused(f"data directory {data}: {reason(error)}", code)
        # Before the journal too. A path that no socket can have would otherwise look like an
        # `ingest` that is away, for ever. Nothing there, or a stale socket, is one that may
        # come.
        if (size := len(os.fsencode(socket))) > MAX_SOCKET_PATH:
            return refused(
                f"socket {socket}: a socket's path is {MAX_SOCKET_PATH} bytes at most,"
                f" this one is {size}",
                EXIT_USAGE,
            )
        if socket.exists() and not socket.is_socket():
            return refused(f"socket {socket}: what is there is not a socket", EXIT_USAGE)
        try:
            sink = Journal(journal)
        except OSError as error:
            # Missing directory, a directory (EISDIR), no permission: the path
            # given can't work, which the operator must fix, so 2 and not 70
            # (a supervisor would restart into the same refusal forever).
            return refused(f"journal {journal}: {reason(error)}", EXIT_USAGE)
        opened.callback(sink.close)
        reports = PortReports(lambda: connect(socket, ACKNOWLEDGEMENT_TIMEOUT))
        opened.callback(reports.close)
        deliverer = Deliverer(
            FollowedAudit(AuditFollower(medium)),
            sink,
            reports,
            lambda: time.time_ns() // 1_000_000,
        )
        stopping = threading.Event()

        # The handler only sets the event; the loop sees it between polls, so a
        # poll is never cut short mid-line (the journal's torn line is for a
        # kill, not for a stop asked).
        def stop(_number: int, _frame: object) -> None:
            stopping.set()

        for number in (signal.SIGTERM, signal.SIGINT):
            on_signal(number, stop)
        # The code follows the `Deliverer`'s final state: STOPPED is 0, and
        # FAILED is 65 or 70 by what failed it, damage in the audit (no restart
        # repairs it), or the journal or a blamed report.
        try:
            deliverer.poll()
            # A stop asked before or during a poll ends the run once that poll
            # is done, with no wait; one asked mid-wait ends the wait at once,
            # and the next poll is the last.
            while not stopping.is_set():
                stopping.wait(POLL_SECONDS)
                deliverer.poll()
            deliverer.stop()
        except AuditDamaged as error:
            return refused(
                f"data directory {data}: audit.log can't be followed: {error}", EXIT_CORRUPTED
            )
        except Blamed as error:
            return refused(f"socket {socket}: {error}", EXIT_SOFTWARE)
        except OSError as error:
            return refused(f"journal {journal}: {reason(error)}", EXIT_SOFTWARE)
        except ValueError as error:
            # Receipts that no report can hold: a failed send, as a journal that fails is.
            # Facts of the audit that contradict each other do not come here, though `Owed`
            # refuses them with a ValueError too: the follower does first, as damage (65).
            return refused(f"journal {journal}: {error}", EXIT_SOFTWARE)
        return 0
