"""`python -m gregoreo serve --config <dir> --data <dir> [--host 127.0.0.1] [--port 8428]`.

The process's composition (spec 2026-12-12-disk-medium-design.md, "The
entry point"): the tenant's config from `--config` (`load_config`), its log
on a `DiskMedium` in `--data`, the store over both (`open_tenant_store`)
with the `Refusing` notifier, and the HTTP server (`serve`). One tenant per
process.

Exit codes:
- 0 after SIGTERM or SIGINT: the server stops, the store and then the
  medium close.
- 2 when `serve` can't start with what it was given, before it binds:
  argparse's code for usage errors, which this is too (a path that doesn't
  work). One line on stderr naming the path; nothing is created.
- 70 (EX_SOFTWARE) after a log failure: fail-stop through the writer
  (writer.exit_process), so the supervisor restarts the process and
  recovery replays the log.

Its only output is one line on stderr once bound, `gregoreo listening on
HOST:PORT`, which says the port when `--port 0` asked for any.
"""

import argparse
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from http.server import HTTPServer
from pathlib import Path
from typing import Any

from gregoreo import open_tenant_store
from gregoreo.application.delivery import Refusing
from gregoreo.config import Config, load_config
from gregoreo.infrastructure.disk_medium import DirectoryLocked, DiskMedium
from gregoreo.infrastructure.http_ingest import serve
from gregoreo.infrastructure.tenant_log import base_of

EXIT_USAGE = 2


class _Refused(Exception):
    """`serve` can't start with these arguments: the one line to print, then exit 2."""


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
    run = commands.add_parser("serve", help="ingest remote write and run the checks")
    run.add_argument("--config", required=True, help="the tenant's config directory")
    run.add_argument("--data", required=True, help="the data directory; must exist")
    run.add_argument("--host", default="127.0.0.1")
    run.add_argument("--port", type=int, default=8428, help="0 for any free port")
    args = parser.parse_args(argv)
    try:
        _serve(Path(args.config), Path(args.data), args.host, args.port, on_signal)
    except _Refused as refusal:
        print(refusal, file=sys.stderr)
        return EXIT_USAGE
    return 0


def _serve(
    config_dir: Path,
    data: Path,
    host: str,
    port: int,
    on_signal: Callable[[int, Any], object],
) -> None:
    # The config first: nothing in the data directory is touched (the
    # medium syncs it, the store may create files) until the config is
    # known to load.
    config = _config(config_dir)
    try:
        medium = DiskMedium(data, base_of)
    except DirectoryLocked:
        raise _Refused(f"data directory in use: {data}") from None
    except (FileNotFoundError, NotADirectoryError, PermissionError) as error:
        raise _Refused(f"data directory {data}: {error.strerror}") from None
    with medium:
        try:
            store = open_tenant_store(medium, config, Refusing())
        except PermissionError as error:
            # Writability is found by trying, here: the first file the
            # store creates (or a file it must open for writing). Options
            # were os.access before opening, which answers for the real
            # uid only, ignores ACLs and read-only mounts, and can change
            # between the check and the use, or this: the operation itself
            # is the test. Nothing was created, since the create is what
            # failed; recovery creates no file before its first one.
            raise _Refused(f"data directory {data}: {error.strerror}: {error.filename}") from None
        # serve owns the store from here and closes it when it returns; the
        # medium (this `with`) closes after it, releasing the directory.
        serve(store, host, port, ready=lambda server: _ready(server, on_signal))


def _config(directory: Path) -> Config:
    """`load_config(directory)`, or a refusal naming the path.

    Missing and not-a-directory are checked here, since `load_config` reads
    a missing directory as an empty config (no tenant.json, no checks): a
    typo in --config would serve with the defaults and no checks, silently.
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
        message = f"{error.strerror}: {error.filename}"
        raise _Refused(f"config directory {directory}: {message}") from None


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
