"""`python -m gregoreo ingest --config <dir> --data <dir> --socket <path>`,
`python -m gregoreo verify --data <dir> [--config <dir>]`,
`python -m gregoreo explain <check> --data <dir> [...]`,
`python -m gregoreo query --data <dir> [--host 127.0.0.1] [--port 9091]`,
`python -m gregoreo deliver --data <dir> --journal <file> --socket <path>` and
`python -m gregoreo gateway --socket <path> [--host 127.0.0.1] [--port 8428]`.

The process's composition (docs/adr/0039, "`python -m gregoreo ingest`"): the
shard's config from `--config` (`load_config`), its log on a `DiskMedium` in
`--data`, the store over both (`open_store`), the ingest port on the Unix domain
socket at `--socket` (`PortServer`), the segment compaction beside it (`disk_compactor`:
a child process builds, the loop writes between frames; docs/adr/0040), and the loop that
runs both (`serve`). One shard per process. HTTP is the `gateway`'s (docs/adr/0080).

Exit codes:
- 0 after SIGTERM or SIGINT: the loop ends, the port, the store and then
  the medium close.
- 2 when `ingest` can't start with what it was given:
  argparse's code for usage errors, which this is too (a path that doesn't
  work: missing, not a directory, not ours to read or write, a read-only
  file system, a file where `wal/` should be, data inside the config; a
  `--socket` that is taken, too long or something else than a socket). One line
  on stderr naming the path. Nothing is created, with one exception: the socket
  is made before the log is opened, so its file stays whenever the start is refused
  after it, with 65 and 70 too.
- 70 (EX_SOFTWARE) after a log failure: fail-stop
  (serving.exit_process), so the supervisor restarts the process and
  recovery replays the log. The same for any other system call that fails
  while the medium or the store opens (ENOSPC, EIO), with one line on
  stderr.
- 65 (EX_DATAERR) when the log is corrupted (WALCorrupted while the store
  opens): one line on stderr naming the data directory and the damage.
  Restarting can't repair it, so a supervisor must stop and page a human,
  not loop; a code of its own lets it tell this from 70 (ADR 0039). After
  "segment N, the active one, is gone from the medium" a restart does harm:
  it would accept the log without that segment (ADR 0078), so the file goes
  back first.
- 1, with Python's traceback, for anything else.

Its own output is one line on stderr once it serves, `gregoreo listening on
PATH`, the path as `--socket` gave it. Warnings
come from `logging`, which with no handler configured prints them to
stderr. An alert prints nothing: `ingest` sends no notification, it owes each
until a client of its port, `deliver`, reports it as delivered.

`verify` reads the whole retained log in `--data` as a full-read start
does (verify_log), on a read-only medium: it writes nothing and takes no
lock, so it runs beside `ingest`. `--config` adds each check's section of
the newest snapshot to what is checked (older snapshots' are framed by the
codec and held by the chain hash); without it the sections are checked at
the codec level only, and the line says so. Exit codes:
- 0, and one line on stdout, `verified N segments, LSN [START, END)`,
  followed without `--config` by `; check sections checked at the codec
  level only (no --config)`. Then a line for each removal of a check whose
  definition is beyond retention, and for each check quarantined.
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

`explain CHECK --data DIR [--group GROUP [--opened LSN]] [--json]`
explains a check's alerts from the audit in `--data` (Explorer, the evidence
contract in gregoreo/query/application/evidence.py), read-only and without a
lock, as `verify` reads: it runs beside `ingest`. Without `--group` it lists
the check's episodes, newest first, one line each with its group key; with
`--group` it explains that group's newest episode, or the one that opened
at `--opened`; GROUP is the key the listing shows or the group's labels
(`host=a,job=api`, `{host="a"}`). `--json` prints the answer the query API serves (the check,
or the episode's evidence) instead of text. The answer's `definitions` map
has an entry per identity its decisions name: the definition the audit
holds, else a note saying it is not recorded. Exit codes:
- 0, and the answer on stdout.
- 1 for a check no fact names, or a group or opening LSN with no episode,
  or an audit with no facts yet (no audit.log at all, or only its header):
  one line on stderr. A label set with no episode also names the labels
  the check groups by, every one of which a group gives. Not 2: the
  arguments are well formed, the audit just holds no such thing (yet).
- 2 for unusable arguments: a `--group` that is neither a key nor a label set, `--opened`
  without `--group`, a `--data` that is missing or not a directory. One line
  on stderr.
- 65 when audit.log can't be followed (damage, another log, a file that
  shrank): one line on stderr, nothing on stdout, since an answer from the
  part before the damage could miss what closed an alert.
- 70 for any other OSError opening the data (EIO), as for `ingest`.

`query --data DIR [--host 127.0.0.1] [--port 9091] [--cache-bytes N]` serves
the shard explorer's API and live stream
(query/adapters/http/query_http.py) from the audit and the log in `--data`,
read-only and without a lock, as `explain` and `verify` read: it starts
whether `ingest` runs or not, and before `ingest` ever wrote.
`--cache-bytes` bounds the decoded cold segments the series cache keeps
(256 MiB by default). It prints
`gregoreo listening on HOST:PORT` once bound, which says the port when `--port 0`
asked for any. Exit codes:
- 0 after SIGTERM or SIGINT.
- 2 for unusable arguments: a `--data` missing or not a directory, a
  negative `--cache-bytes`, a port that can't be had.
- 70 for any other OSError opening the data (EIO), as for `ingest`.
- 1, with Python's traceback, for anything else.
A damaged audit or log is not an exit: `query` keeps what it folded and
says why it stopped following in `/api/shard`'s `reader`.

`deliver --data DIR --journal FILE --socket PATH` journals the notifications owed by the audit
in `--data` (read-only) into FILE and reports them to the `ingest` at PATH; its wiring and exit
codes are its composition root's, gregoreo/deliver/compose.py.
`gateway --socket PATH` takes HTTP and reports to the `ingest` at PATH; its root is
gregoreo/gateway/compose.py.

Every command, on a platform other than Linux (ADR 0052), exits 2 before it
opens anything, with one line on stderr naming the command that runs it in containers.
"""

import argparse
import errno
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from contextlib import ExitStack
from http.server import HTTPServer
from pathlib import Path
from typing import Any

from gregoreo.deliver import compose
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.status_json import series_text
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DirectoryLocked, DiskMedium
from gregoreo.facts.infrastructure.open_log import LogNotCreated
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.facts.infrastructure.wal import WALCorrupted
from gregoreo.gateway import compose as gateway_compose
from gregoreo.ingest import open_store
from gregoreo.ingest.adapters.port.port_server import PortServer, listen
from gregoreo.ingest.adapters.port.serving import serve
from gregoreo.ingest.application.config import Config, load_config
from gregoreo.ingest.domain.defined_checks import TooManyChecks
from gregoreo.ingest.infrastructure.compactor import disk_compactor
from gregoreo.query import open_explorer, open_live_shard
from gregoreo.query.adapters.cli import explain_cli as explain_text
from gregoreo.query.adapters.http.query_http import DEFAULT_PORT, serve_query
from gregoreo.query.application.evidence import check as check_answer
from gregoreo.query.application.evidence import evidence
from gregoreo.query.application.explorer import Explorer
from gregoreo.query.application.fragments import page_renderers
from gregoreo.query.application.series_cache import DEFAULT_CACHE_BYTES
from gregoreo.query.domain.episodes import Episode
from gregoreo.verify import LogKeptMoving, verify_log

EXIT_USAGE = 2
EXIT_LOG_FAILURE = 70  # serving.exit_process's code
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

    def _reason(error: OSError) -> str:
        """The error's text, and the file it names if it names one (never "None")."""
        reason = error.strerror or str(error)
        return reason if error.filename is None else f"{reason}: {error.filename}"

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

    def _grouping(episodes: Sequence[Episode]) -> str:
        """What a label set must give to name one of the check's groups: every label
        it groups by (its `independent_by`), `name=` for one a series lacks.

        Learned from the episodes' groups, which hold every grouping label (a
        missing one as ""), whether the definition is recorded, and interpreted, or
        not. Each version's labels when versions differ; nothing when the check
        never fired, as there is no group to learn them from.
        Options were saying only "no episode" (a reader who wrote `host=a` for a
        check grouping by host and job is left guessing) or the labels (this).
        """
        sets = sorted({tuple(name for name, _ in e.group.pairs) for e in episodes})
        if not sets:
            return ""
        named = " or ".join(", ".join(names) or "none: its one group is {}" for names in sets)
        return (
            f"; a group gives every label the check groups by ({named}),"
            " name= for one a series lacks"
        )

    def _config(directory: Path) -> Config:
        """`load_config(directory)`, or a refusal naming the path.

        Missing and not-a-directory are checked here, since `load_config` reads
        a missing directory as an empty config (no shard.json, no checks): a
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

    def _answer(explorer: Explorer, data: Path, group: tuple[str, Labels | None] | None) -> str:
        name, opened, as_json = args.check, args.opened, args.json
        view = explorer.view
        found = check_answer(view, name, explorer.definition)
        if found is None:
            raise _Refused(
                f"no check named {name!r} in the audit of {data} (read to LSN {view.lsn})", 1
            )
        if group is None:
            return explain_text.as_json(found) if as_json else explain_text.listing(found)
        key, labels = group
        # Named as it was given: the labels when given as labels, else the key.
        shown = key if labels is None else series_text(labels)
        # The newest episode of the group, or the one that opened at --opened.
        lsns = [e.opening_lsn for e in view.episodes(name) if e.group_key == key]
        if not lsns:
            hint = "" if labels is None else _grouping(view.episodes(name))
            raise _Refused(
                f"check {name!r} has no episode of group {shown} in the audit of {data}{hint}", 1
            )
        lsn = lsns[-1] if opened is None else opened
        answer = evidence(view, name, key, lsn, explorer.definition)
        if answer is None:
            raise _Refused(
                f"check {name!r} has no episode of group {shown} opened at LSN {opened}"
                f" in the audit of {data}",
                1,
            )
        return explain_text.as_json(answer) if as_json else explain_text.episode(answer)

    # Linux only (ADR 0052): the log's durability rests on Linux's
    # fdatasync semantics, and no other platform's sync is kept. Refused
    # here, before anything is opened, so a refusal changes nothing (before
    # this check, a start on macOS failed on the missing os.fdatasync after
    # it had created a 0-byte catalog). The check reads `sys.platform`, the
    # kernel the ADR names, not a feature such as `hasattr(os, "fdatasync")`,
    # which other unsupported systems pass. It is read here, in the body, so
    # a test that patches it is seen; this is the one platform read in
    # gregoreo/. Code 2, as for other unusable starting conditions.
    if sys.platform != "linux":
        print(
            "gregoreo supports Linux only (ADR 0052); run it in its containers: "
            "docker compose up (README.md, Quick start)",
            file=sys.stderr,
        )
        return 2

    def _byte_count(text: str) -> int:
        """`--cache-bytes`: a count of bytes, 0 or more (argparse's error otherwise)."""
        count = int(text)  # a ValueError is argparse's "invalid _byte_count value"
        if count < 0:
            raise argparse.ArgumentTypeError(f"{text} is negative")
        return count

    parser = argparse.ArgumentParser(prog="python -m gregoreo")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("ingest", help="write the log and run the checks")
    run.add_argument("--config", required=True, help="the shard's config directory")
    run.add_argument("--data", required=True, help="the data directory; must exist")
    run.add_argument("--socket", required=True, help="serve the ingest port on a Unix socket here")
    check = commands.add_parser("verify", help="read the whole log and check it, read-only")
    check.add_argument("--data", required=True, help="the data directory")
    check.add_argument("--config", help="the shard's config: its checks' sections are checked")
    why = commands.add_parser("explain", help="explain a check's alerts from the audit, read-only")
    why.add_argument("check", help="the check's name")
    why.add_argument(
        "--group", help='a group: its key, as the listing shows, or labels (host=a or {host="a"})'
    )
    why.add_argument("--opened", type=int, help="with --group: the LSN the episode opened at")
    why.add_argument("--data", required=True, help="the data directory")
    why.add_argument("--json", action="store_true", help="print the answer as JSON")
    query = commands.add_parser("query", help="serve the shard explorer's API, read-only")
    query.add_argument("--data", required=True, help="the data directory")
    query.add_argument("--host", default="127.0.0.1")
    query.add_argument("--port", type=int, default=DEFAULT_PORT, help="0 for any free port")
    query.add_argument(
        "--cache-bytes",
        type=_byte_count,
        default=DEFAULT_CACHE_BYTES,
        help="decoded cold segments kept in memory, in bytes (default 256 MiB)",
    )
    deliver = commands.add_parser("deliver", help="journal what is owed and report it to ingest")
    deliver.add_argument("--data", required=True, help="the data directory, read-only")
    deliver.add_argument("--journal", required=True, help="the journal file, appended to")
    deliver.add_argument("--socket", required=True, help="the Unix socket ingest listens on")
    gateway = commands.add_parser("gateway", help="take HTTP and report to ingest by its port")
    gateway.add_argument("--socket", required=True, help="the Unix socket ingest listens on")
    gateway.add_argument("--host", default="127.0.0.1")
    gateway.add_argument("--port", type=int, default=8428, help="0 for any free port")
    args = parser.parse_args(argv)
    if args.command == "deliver":
        return compose.run(Path(args.data), Path(args.journal), Path(args.socket), on_signal)
    if args.command == "gateway":
        return gateway_compose.run(Path(args.socket), args.host, args.port, on_signal)

    # The commands, each a closure over `args`; the dispatch follows them.
    def _verify() -> str:
        """What `verify` prints: its line, then one per quarantine its replay found;
        or a refusal (65 for a mismatch of the log's bytes)."""
        config = None if args.config is None else _config(Path(args.config))
        data = Path(args.data)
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
            except WALCorrupted as error:
                # As ingest reports a log it can't start on (65), with the segment
                # and the check verify_log names.
                raise _Refused(
                    f"data directory {data}: corrupted log: {error}", EXIT_CORRUPTED
                ) from None
        line = f"verified {report.segments} segments, LSN [{report.start}, {report.end})"
        # Said, not left out: an operator reads "verified" as "everything was
        # checked". On the same line, so a script reads the whole verdict in the
        # first one, and on stdout with it: it qualifies the success, it reports no
        # failure. Options were requiring --config (verify then can't run without
        # the shard's repo, on a host that has only the data), saying nothing
        # (a silent gap), or saying so (this).
        if not report.sections_restored:
            line += "; check sections checked at the codec level only (no --config)"
        return "\n".join([line, *report.beyond_retention, *report.quarantined])

    def _explain() -> str:
        """What `explain` prints, or a refusal: 1 for an unknown check or episode,
        2 for unusable arguments, 65 for an audit that can't be followed, 70 for
        any other OSError opening the data."""
        if args.opened is not None and args.group is None:
            raise _Refused("--opened needs --group: it picks one of a group's episodes")
        group: tuple[str, Labels | None] | None = None
        if args.group is not None:
            try:
                group = explain_text.parse_group(args.group)
            except ValueError as error:
                raise _Refused(str(error)) from None
        data = Path(args.data)
        try:
            with open_explorer(data) as explorer:
                # Twice: the follower calls damage only when two reads agree (a
                # writer's restart can show a passing one; audit_follower.py), so
                # one read could print a prefix as if it were the whole audit. The
                # second also takes what `ingest` appended meanwhile. Options were
                # one read (fast, and damage read as "no more facts"), reading
                # until nothing is new (it may never end beside a busy `ingest`),
                # or two.
                explorer.refresh()
                explorer.refresh()
                if explorer.problem is not None:
                    raise _Refused(
                        f"data directory {data}: audit.log can't be followed: {explorer.problem}",
                        EXIT_CORRUPTED,
                    )
                if explorer.view.lsn == -1:
                    # Nothing to explain anywhere, which "no check named ..." would
                    # hide: a data directory `ingest` hasn't started in yet, or one
                    # whose audit holds its header and nothing after it.
                    held = "holds none" if (data / AUDIT).exists() else None
                    where = f"audit.log in {data} {held}" if held else f"no audit.log in {data}"
                    raise _Refused(f"the audit holds no facts yet ({where})", 1)
                return _answer(explorer, data, group)
        except OSError as error:
            # Opening the medium (missing, not a directory, EACCES: 2), or a
            # read failing under it (EIO: 70). The follower turns its own read
            # errors into `problem`, so this is mostly the open.
            raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None

    def _query() -> None:
        """Serve the shard in `--data` until a signal; or a refusal before binding."""
        data = Path(args.data)
        with ExitStack() as opened:
            try:
                # The page's cards read the definitions' thresholds, as its API does;
                # its open alerts' FIRING ends at the live shard's newest sample,
                # and its watch says what is overdue. All are asked at each render
                # (after `live` is bound: no render runs before a stream follows it).
                renderers = page_renderers(
                    lambda identity: live.definition(identity),
                    lambda: live.newest(),
                    lambda: live.overdue,
                )
                live = opened.enter_context(open_live_shard(data, args.cache_bytes, **renderers))
            except OSError as error:
                # Opening the media (missing, not a directory, EACCES: 2) or the
                # series cache's first fold failing under them (EIO: 70); the
                # followers turn their own read errors into a problem, not this.
                raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None
            bound = False

            def on_bound(server: HTTPServer) -> None:
                nonlocal bound
                bound = True

                def stop() -> None:
                    # From a thread of its own: `shutdown` waits for
                    # `serve_forever` to return, which runs on the very thread
                    # the signal handler interrupted, a deadlock.
                    threading.Thread(
                        target=server.shutdown, name="gregoreo-stop", daemon=True
                    ).start()

                # !s: typeshed allows a bytes host; an AF_INET server's is a str, as
                # the servers' own server_bind reads it.
                host, port = server.server_address[:2]
                ready(f"{host!s}:{port}", on_signal, stop)

            try:
                serve_query(live, args.host, args.port, on_bound)
            except OSError as error:
                if bound:
                    raise
                raise _Refused(
                    f"cannot listen on {args.host}:{args.port}: {_reason(error)}"
                ) from None

    def _ingest() -> None:
        config_dir, data = Path(args.config), Path(args.data)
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
        with medium, ExitStack() as opened:
            # After the lock on the data directory, so a second `ingest` on it does not
            # get as far as the socket; before the store, which writes to the log as it
            # opens, and a refused start leaves the log as it was. A client that
            # connects while the store recovers waits in the backlog. Whatever the
            # reason, 2: it is the path that cannot be used, not the log.
            try:
                listener = opened.enter_context(listen(Path(args.socket)))
            except OSError as error:
                raise _Refused(f"cannot listen on {args.socket}: {_reason(error)}") from None
            try:
                store = open_store(medium, config)
            except OSError as error:
                # Writability is found by trying, here: the first file the
                # store creates (or a file it must open for writing). Options
                # were os.access before opening, which answers for the real
                # uid only, ignores ACLs and read-only mounts, and can change
                # between the check and the use, or this: the operation itself
                # is the test. Nothing was created, since the create is what
                # failed; recovery creates no file before its first one.
                raise _Refused(f"data directory {data}: {_reason(error)}", _code(error)) from None
            except WALCorrupted as error:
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
            except TooManyChecks as error:
                # The config has more checks than a shard may have (ADR 0086): said by the
                # aggregate that counts them, so not by `load_config`. No wider: a fact too
                # large for the log is no fault of the config.
                raise _Refused(f"config directory {config_dir}: {error}") from None
            # `serve` owns the store and the port from here and closes them when it
            # returns; the medium (this `with`) closes after them, releasing the directory.
            #
            # Segment compaction (compactor.py): a child process builds each
            # closed segment's `.col` from its file in `data`, and the loop
            # appends it between frames.
            serve(
                store,
                PortServer(store, listener),
                lambda stop: ready(args.socket, on_signal, stop),
                compactor=disk_compactor(store, data_root),
            )

    try:
        if args.command == "verify":
            print(_verify())
        elif args.command == "explain":
            print(_explain())
        elif args.command == "query":
            _query()
        else:
            _ingest()
    except _Refused as refusal:
        print(refusal, file=sys.stderr)
        return refusal.code
    return 0


# What an OSError opening the medium or the store says about --data. These
# say the path can't work as given, which the operator must fix: 2, and a
# supervisor that stops on usage errors stops. Missing and not-a-directory
# (`--data` itself, or a file where `wal/` should be), not ours to read or
# write, a read-only file system (EROFS is no PermissionError in Python).
_USAGE = frozenset({errno.ENOENT, errno.ENOTDIR, errno.EACCES, errno.EPERM, errno.EROFS})


# Public, not a closure in `main`: tests/lazyfs/driver.py, the crash harness,
# calls it too, so the store it drives stops on signals as the real process does.
def ready(where: str, on_signal: Callable[[int, Any], object], stop: Callable[[], None]) -> None:
    """Bound: from now on call `stop` on SIGTERM and SIGINT, and say that it listens on
    `where`, a socket's path or HOST:PORT.

    The handlers are installed here, once there is a server to stop, and
    not before: until then the defaults apply (SIGTERM ends the process,
    SIGINT raises KeyboardInterrupt), and a store still recovering is left
    as a kill -9 would leave it, which recovery handles anyway. And they are
    installed before the line is printed: whoever reads it (a supervisor, a
    test) may send a signal at once, which must be a graceful stop.

    `stop` asks the server to stop and returns, and the server's own call then
    returns the ordinary way, its store closed. The other option, raising
    SystemExit in the handler, unwinds whatever the main thread was doing,
    which may be a write or the cleanup itself, cut short. A second signal
    asks again, which is harmless.
    """

    def handle(_number: int, _frame: object) -> None:
        stop()

    for number in (signal.SIGTERM, signal.SIGINT):
        on_signal(number, handle)
    print(f"gregoreo listening on {where}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    sys.exit(main())
