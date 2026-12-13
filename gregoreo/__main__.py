"""`python -m gregoreo ingest --config <dir> --data <dir> [--host 127.0.0.1] [--port 8428]`
and `python -m gregoreo verify --data <dir> [--config <dir>]`.

The process's composition (docs/adr/0039, "`python -m gregoreo ingest`"): the
tenant's config from `--config` (`load_config`), its log on a `DiskMedium` in
`--data`, the store over both (`open_tenant_store`) with the `Refusing`
notifier, the HTTP server (`serve`), and the segment compaction in the
background (`disk_compactor`: a spawned child builds, the writer writes;
docs/adr/0040). One tenant per process.

Exit codes:
- 0 after SIGTERM or SIGINT: the server stops, the store and then the
  medium close.
- 2 when `ingest` can't start with what it was given, before it binds:
  argparse's code for usage errors, which this is too (a path that doesn't
  work: missing, not a directory, not ours to read or write, a read-only
  file system, a file where `wal/` should be, data inside the config). One
  line on stderr naming the path; nothing is created.
- 70 (EX_SOFTWARE) after a log failure: fail-stop through the writer
  (writer.exit_process), so the supervisor restarts the process and
  recovery replays the log. The same for any other system call that fails
  while the medium or the store opens (ENOSPC, EIO), with one line on
  stderr.
- 65 (EX_DATAERR) when the log is corrupted (WalCorrupted while the store
  opens): one line on stderr naming the data directory and the damage.
  Restarting can't repair it, so a supervisor must stop and page a human,
  not loop; a code of its own lets it tell this from 70 (ADR 0039).
- 1, with Python's traceback, for anything else.

Its own output is one line on stderr once bound, `gregoreo listening on
HOST:PORT`, which says the port when `--port 0` asked for any. Warnings
come from `logging`, which with no handler configured prints them to
stderr: a notifier that fails prints "notifier failed; N transition(s)
stay pending" with its traceback, and `ingest` has no notifier yet
(`Refusing`), so its first decision prints one.

`verify` reads the whole retained log in `--data` as a full-read start
does (verify_log), on a read-only medium: it writes nothing and takes no
lock, so it runs beside `ingest`. `--config` adds each check's section of
the newest snapshot to what is checked (older snapshots' are framed by the
codec and held by the chain hash); without it the sections are checked at
the codec level only, and the line says so. Exit codes:
- 0, and one line on stdout, `verified N segments, LSN [START, END)`,
  followed without `--config` by `; check sections checked at the codec
  level only (no --config)`.
- 65 (EX_DATAERR) on any mismatch: one line on stderr, `data directory D:
  corrupted log: ...`, naming the segment and the check that failed.
- 75 (EX_TEMPFAIL) when the log changed under every pass (beside a busy
  `ingest`): one line on stderr, `data directory D: the log changed under
  verify N times; run it again (the last pass: ...)`. Nothing was found
  damaged; run it again later.
- 2 for unusable arguments: `--data` missing, not a directory, not ours to
  read (a segment included), or holding no log (none of its files, or one
  caught mid-creation, with nothing acknowledged); a bad `--config`. One
  line on stderr. A directory that kept the log's catalog but lost every
  segment is 65, as for `ingest`: data was acknowledged and is gone.
- 70 for any other OSError (EIO), as for `ingest`.
- 1, with Python's traceback, for anything else, as for `ingest`: a bug,
  whose traceback is what a fix needs.
"""

import argparse
import errno
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from http.server import HTTPServer
from pathlib import Path
from typing import Any

from gregoreo import LogKeptMoving, LogNotCreated, open_tenant_store, verify_log
from gregoreo.application.delivery import Refusing
from gregoreo.config import Config, load_config
from gregoreo.infrastructure.compactor import disk_compactor
from gregoreo.infrastructure.disk_medium import DirectoryLocked, DiskMedium
from gregoreo.infrastructure.http_ingest import serve
from gregoreo.infrastructure.tenant_log import base_of
from gregoreo.infrastructure.wal import WalCorrupted

EXIT_USAGE = 2
EXIT_LOG_FAILURE = 70  # writer.exit_process's code
EXIT_CORRUPTED = 65  # sysexits.h EX_DATAERR: the input data was incorrect
EXIT_TEMPFAIL = 75  # sysexits.h EX_TEMPFAIL: a temporary failure, try again later


class _Refused(Exception):
    """`ingest` can't start: the one line to print, and the code to exit with."""

    def __init__(self, line: str, code: int = EXIT_USAGE) -> None:
        super().__init__(line)
        self.code = code


def main(
    argv: Sequence[str] | None = None,
    *,
    on_signal: Callable[[int, Any], object] = signal.signal,
) -> int:
    """Run the command in `argv` (sys.argv's by default); the exit code.

    `on_signal` installs the SIGTERM and SIGINT handlers, `signal.signal` by
    default; tests pass one that keeps them, since pytest owns the signals
    of the process they run in, and only the main thread may install one.
    """
    parser = argparse.ArgumentParser(prog="python -m gregoreo")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("ingest", help="ingest remote write and run the checks")
    run.add_argument("--config", required=True, help="the tenant's config directory")
    run.add_argument("--data", required=True, help="the data directory; must exist")
    run.add_argument("--host", default="127.0.0.1")
    run.add_argument("--port", type=int, default=8428, help="0 for any free port")
    check = commands.add_parser("verify", help="read the whole log and check it, read-only")
    check.add_argument("--data", required=True, help="the data directory")
    check.add_argument("--config", help="the tenant's config: its checks' sections are checked")
    args = parser.parse_args(argv)
    try:
        if args.command == "verify":
            config = None if args.config is None else Path(args.config)
            print(_verify(Path(args.data), config))
        else:
            _ingest(Path(args.config), Path(args.data), args.host, args.port, on_signal)
    except _Refused as refusal:
        print(refusal, file=sys.stderr)
        return refusal.code
    return 0


def _verify(data: Path, config_dir: Path | None) -> str:
    """The line `verify` prints, or a refusal (65 for a mismatch)."""
    config = None if config_dir is None else _config(config_dir)
    try:
        medium = DiskMedium(data, base_of, read_only=True)
    except OSError as error:
        raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None
    with medium:
        try:
            report = verify_log(medium, config)
        except LogNotCreated as error:
            # No log, or one caught mid-creation (a crash before its first
            # snapshot, or `ingest` creating it now): nothing was acknowledged,
            # so nothing can be damaged. Options were 65 (corruption: a
            # supervisor would page for a state the next start repairs), 70
            # (a disk failure: a retry loop for a state that isn't one) or 2,
            # as for any --data that holds no log to verify (this).
            raise _Refused(f"data directory {data}: {error}") from None
        except LogKeptMoving as error:
            # Every pass saw `ingest` move the log, none found damage on a log
            # that stood still: not a verdict on the data. sysexits'
            # EX_TEMPFAIL (75), "try again later", so a timer or supervisor
            # can run it again and page only for 65. Options were 65 (what
            # this was: a busy `ingest` paged as corruption), retrying until a
            # pass finishes (a `verify` that may never return beside an
            # `ingest` that never rests, holding its descriptors meanwhile),
            # or 75 (this), the retry left to whoever runs it.
            raise _Refused(f"data directory {data}: {error}", EXIT_TEMPFAIL) from None
        except OSError as error:
            raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None
        except WalCorrupted as error:
            # As ingest reports a log it can't start on (65), with the segment
            # and the check verify_log names.
            raise _Refused(
                f"data directory {data}: corrupted log: {error}", EXIT_CORRUPTED
            ) from None
    line = f"verified {report.segments} segments, LSN [{report.start}, {report.end})"
    if report.sections_restored:
        return line
    # Said, not left out: an operator reads "verified" as "everything was
    # checked". On the same line, so the output stays one line a script can
    # read, and on stdout with it: it qualifies the success, it reports no
    # failure. Options were requiring --config (verify then can't run without
    # the tenant's repo, on a host that has only the data), saying nothing
    # (a silent gap), or saying so (this).
    return f"{line}; check sections checked at the codec level only (no --config)"


def _ingest(
    config_dir: Path,
    data: Path,
    host: str,
    port: int,
    on_signal: Callable[[int, Any], object],
) -> None:
    # Data never lands in the config (ADR 0026: the config is a reviewed
    # repo). Resolved, so a symlink or a "config/../config/data" can't hide
    # it; checked before anything is opened. Options were refusing only an
    # equal path (data in a subdirectory of the config would still be
    # committed by a careless `git add`) or this.
    config_root, data_root = config_dir.resolve(), data.resolve()
    if data_root == config_root or config_root in data_root.parents:
        raise _Refused(f"data directory {data} is inside the config directory {config_dir}")
    # The config first: nothing in the data directory is touched (the
    # medium syncs it, the store may create files) until the config is
    # known to load.
    config = _config(config_dir)
    try:
        medium = DiskMedium(data, base_of)
    except DirectoryLocked:
        raise _Refused(f"data directory in use: {data}") from None
    except OSError as error:
        raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None
    with medium:
        try:
            store = open_tenant_store(medium, config, Refusing())
        except OSError as error:
            # Writability is found by trying, here: the first file the
            # store creates (or a file it must open for writing). Options
            # were os.access before opening, which answers for the real
            # uid only, ignores ACLs and read-only mounts, and can change
            # between the check and the use, or this: the operation itself
            # is the test. Nothing was created, since the create is what
            # failed; recovery creates no file before its first one.
            raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None
        except WalCorrupted as error:
            # Recovery found a log it can't trust (a bad CRC, a gap between
            # segments). Options were 1 with the traceback (what this was:
            # a supervisor that restarts on any failure restarts into the
            # same corruption forever), 70 (the same loop, by design: 70
            # means "restart me"), or a code of its own, 65 (EX_DATAERR),
            # which a supervisor can list as "don't restart". The one line
            # carries what the traceback said that matters: which file and
            # where.
            line = f"data directory {data}: corrupted log: {error}"
            raise _Refused(line, EXIT_CORRUPTED) from None
        # `serve` owns the store from here and closes it when it returns; the
        # medium (this `with`) closes after it, releasing the directory.
        bound = False

        def ready(server: HTTPServer) -> None:
            nonlocal bound
            bound = True
            _ready(server, on_signal)

        # Segment compaction in the background (compactor.py): a spawned
        # child builds each closed segment's `.col` from its file in
        # `data`, the writer appends it between batches.
        try:
            serve(store, host, port, ready=ready, compactor=disk_compactor(store, data_root))
        except OSError as error:
            if bound:
                raise
            # The port is taken, or the host isn't this machine's: a usage
            # error like a bad path (2). After binding, an OSError is a bug
            # and keeps its traceback.
            raise _Refused(f"cannot listen on {host}:{port}: {_reason(error)}") from None


# What an OSError opening the medium or the store says about --data. These
# say the path can't work as given, which the operator must fix: 2, and a
# supervisor that stops on usage errors stops. Missing and not-a-directory
# (`--data` itself, or a file where `wal/` should be), not ours to read or
# write, a read-only file system (EROFS is no PermissionError in Python).
_USAGE = frozenset({errno.ENOENT, errno.ENOTDIR, errno.EACCES, errno.EPERM, errno.EROFS})


def _code(error: OSError) -> int:
    """2 if the error is the arguments' (see _USAGE), else 70: the disk failed.

    Any other OSError (EIO, ENOSPC) is the log failing, as it does under a
    batch, wherever it is met first: the root's sync, recovery's reads, the
    first create. So the same code as fail-stop (70), and the supervisor
    restarts as it would then. Options were splitting by where it happened
    (what this did: EIO from the medium's open was 2, the same EIO a call
    later 70, and a stray `wal` file 70, a restart loop for a bad --data),
    or a traceback and Python's 1 (a code that says nothing).
    """
    return EXIT_USAGE if error.errno in _USAGE else EXIT_LOG_FAILURE


def _reason(error: OSError) -> str:
    """The error's text, and the file it names if it names one (never "None")."""
    reason = error.strerror or str(error)
    return reason if error.filename is None else f"{reason}: {error.filename}"


def _config(directory: Path) -> Config:
    """`load_config(directory)`, or a refusal naming the path.

    Missing and not-a-directory are checked here, since `load_config` reads
    a missing directory as an empty config (no tenant.json, no checks): a
    typo in --config would ingest with the defaults and no checks, silently.
    """
    if not directory.exists():
        raise _Refused(f"config directory {directory}: No such file or directory")
    if not directory.is_dir():
        raise _Refused(f"config directory {directory}: Not a directory")
    try:
        return load_config(directory)
    except ValueError as error:  # its messages name the file at fault
        raise _Refused(f"config directory {directory}: {error}") from None
    except OSError as error:  # a file it can't read, e.g. EACCES
        raise _Refused(f"config directory {directory}: {_reason(error)}") from None


def _ready(server: HTTPServer, on_signal: Callable[[int, Any], object]) -> None:
    """Bound: say where, and from now on stop on SIGTERM and SIGINT.

    The handlers are installed here, once there is a server to stop, and
    not before: until then the defaults apply (SIGTERM ends the process,
    SIGINT raises KeyboardInterrupt), and a store still recovering is left
    as a kill -9 would leave it, which recovery handles anyway.

    The handler stops the server from a thread of its own. Options were
    raising SystemExit in the handler (as bench/stack_node.py does: it
    unwinds whatever the main thread was doing, which may be inside
    `serve`'s own cleanup, and the cleanup is then cut short), calling
    `server.shutdown()` in the handler (it waits for `serve_forever` to
    return, but that runs on this very thread, which the handler
    interrupted: a deadlock), or this: the handler starts a thread that
    asks the server to stop, and `serve` returns the ordinary way, its
    writer drained and its store closed. A second signal asks again, which
    is harmless.
    """
    host, port = server.server_address[:2]
    print(f"gregoreo listening on {host}:{port}", file=sys.stderr, flush=True)

    def stop(number: int, frame: object) -> None:
        threading.Thread(target=server.shutdown, name="gregoreo-stop", daemon=True).start()

    for number in (signal.SIGTERM, signal.SIGINT):
        on_signal(number, stop)


if __name__ == "__main__":
    sys.exit(main())
