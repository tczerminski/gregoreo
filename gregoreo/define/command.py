"""`gregoreo checks define FILE… | remove NAME… | list`: its arguments, what it prints, and
its exit codes (gregoreo/define/README.md).
"""

import json
import os
import sys
from argparse import SUPPRESS, ArgumentParser, Namespace
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import TextIO

from gregoreo.define.exchange import (
    EXIT_SOFTWARE,
    EXIT_USAGE,
    NOTHING_WRITTEN,
    UNKNOWN,
    Fate,
    Stopped,
)
from gregoreo.define.in_force import Damaged, NoLog, following, read
from gregoreo.define.report import EXIT_REFUSED, Asked, report
from gregoreo.define.source import compile_check
from gregoreo.facts.domain.checks.definition import name_in

EXIT_INTERRUPTED = 130  # 128 + SIGINT, as a shell has it for what Ctrl-C ended

# The most bytes in the path of a Unix socket on Linux, where 108 hold it with its zero. A
# longer one fails at each connect with a text that says no number.
_MAX_SOCKET_PATH = 107


def add_arguments(checks: ArgumentParser) -> None:
    """The verbs, and what each takes.

    `--data` and `--socket` may stand before the verb as well as after it, so that a wrapper
    (the service in compose.yaml) gives them and a person types the rest. argparse cannot
    require an option in one of two places, so `run` does, by `needs`.
    """

    def _places(parser: ArgumentParser, *names: str, default: object) -> None:
        texts = {
            "data": "the data directory, read-only",
            "socket": "the socket `ingest` listens on",
        }
        for name in names:
            parser.add_argument(f"--{name}", default=default, help=texts[name])

    _places(checks, "data", "socket", default=None)
    verbs = checks.add_subparsers(dest="verb", required=True)
    for verb, given, text in (
        ("define", "FILE", "define the check in each file, all or none"),
        ("remove", "NAME", "remove the checks of these names, all or none"),
    ):
        parser = verbs.add_parser(verb, help=text)
        parser.add_argument("given", nargs="+", metavar=given)
        # SUPPRESS: a default here would overwrite what stood before the verb.
        _places(parser, "data", "socket", default=SUPPRESS)
        parser.set_defaults(needs=("data", "socket"), usage_error=parser.error)
    listed = verbs.add_parser("list", help="the checks in force, by the audit alone")
    listed.add_argument("--json", action="store_true", help="print them as JSON")
    _places(listed, "data", default=SUPPRESS)
    listed.set_defaults(needs=("data",), usage_error=listed.error)


def run(arguments: Namespace, clock: Callable[[], float], sleep: Callable[[float], object]) -> int:
    """Do what the arguments say; the exit code."""

    def _python_spelling(character: str) -> str:
        return ascii(character)[1:-1]

    def _json_spelling(character: str) -> str:
        return json.dumps(character)[1:-1]

    def _say(
        stream: TextIO | None,
        lines: Iterable[str],
        spelling: Callable[[str], str] = _python_spelling,
    ) -> str | None:
        """Print each line so that it stays one line of this command's; why that failed, if it
        did.

        A name is any text. Printed as it is, one with a line break would forge a line, and
        one with an escape sequence colour or erase others. Quoting every name was the option:
        safe too, and then no name could be copied to the next command as it stands.
        What the stream's encoding lacks is escaped as well.

        An output that fails changes nothing: what was written is written, and the exit code
        says so. A script that read 1 for a check that is defined would define it again. A
        reader that has gone (`| head -1`) is no failure. Python flushes once more as it ends,
        so the stream is pointed at nothing, as Python's documentation has it for SIGPIPE.
        """
        if stream is None:  # Python's word for a descriptor that was closed, `>&-`
            return "it is closed"
        encoding = stream.encoding or "utf-8"

        def _shown(character: str) -> str:
            fits = character.isprintable() and character.encode(encoding, "ignore")
            return character if fits else spelling(character)

        try:
            for line in lines:
                print("".join(map(_shown, line)), file=stream)
            stream.flush()
        except OSError as error:
            nothing = os.open(os.devnull, os.O_WRONLY)
            os.dup2(nothing, stream.fileno())
            os.close(nothing)
            return None if isinstance(error, BrokenPipeError) else error.strerror or str(error)
        return None

    def _files(paths: Sequence[Path]) -> list[Asked]:
        """The definition in each file; Stopped with every file's fault, so that one round
        mends them all."""
        faults: list[str] = []
        found: dict[str, Asked] = {}
        for at, path in enumerate(paths):
            if path in paths[:at]:
                faults.append(f"{path}: given twice")
                continue
            try:
                definition = compile_check(path)
            except ValueError as error:
                faults.append(str(error))
                continue
            name = name_in(definition)
            if name in found:
                faults.append(f"{path}: check name {name!r} is already used by {found[name].given}")
            else:
                found[name] = Asked(str(path), name, definition)
        if faults:
            raise Stopped(EXIT_REFUSED, *faults, "nothing was sent")
        return list(found.values())

    def _names(names: Sequence[str]) -> list[Asked]:
        if twice := [name for at, name in enumerate(names) if name in names[:at]]:
            raise Stopped(
                EXIT_REFUSED, *(f"{name}: given twice" for name in twice), "nothing was sent"
            )
        return [Asked(name, name, None) for name in names]

    def _list(data: Path) -> tuple[list[str], list[str]]:
        try:
            in_force = read(data).in_force
        except NoLog:
            in_force, none = {}, f"no audit log in {data} yet"
        else:
            none = f"no check is in force in {data}"
        held = [in_force[name] for name in sorted(in_force)]
        if arguments.json:
            answer = json.dumps(
                [
                    {"check": one.event.check, "version": one.event.version, "lsn": one.lsn}
                    for one in held
                ],
                indent=2,
                ensure_ascii=False,
            )
            lines = answer.split("\n")
        else:
            lines = [f"{one.event.identity} at LSN {one.lsn}" for one in held]
        return lines, [] if held else [none]

    def _report(data: Path, socket: Path) -> tuple[list[str], list[str]]:
        if (size := len(os.fsencode(socket))) > _MAX_SOCKET_PATH:
            raise Stopped(
                EXIT_USAGE,
                f"socket {socket}: a socket's path is {_MAX_SOCKET_PATH} bytes at most,"
                f" this one is {size}",
            )
        # Asked here, as a connect to a file is refused like one to a socket nobody listens
        # at. One that is not there yet is waited for: `ingest` makes it.
        if socket.exists() and not socket.is_socket():
            raise Stopped(EXIT_USAGE, f"socket {socket}: what is there is not a socket")
        given = arguments.given
        asked = _files([*map(Path, given)]) if arguments.verb == "define" else _names(given)
        with following(data) as reading:
            return report(asked, reading, data, socket, clock, sleep, fate)

    if missing := [f"--{name}" for name in arguments.needs if getattr(arguments, name) is None]:
        arguments.usage_error(f"the following arguments are required: {', '.join(missing)}")
    data = Path(arguments.data)
    fate = Fate()
    try:
        if arguments.verb == "list":
            out, err = _list(data)
        else:
            out, err = _report(data, Path(arguments.socket))
        as_json = arguments.verb == "list" and arguments.json
        failed = _say(sys.stdout, out, _json_spelling if as_json else _python_spelling)
        if failed:  # never empty: Python's own errors have a text as the system's do
            err = [*err, f"the output failed: {failed}"]
        _say(sys.stderr, err)
        return 0
    except KeyboardInterrupt:
        # Once a bundle went out, also after its answer: `list` says it in any case, and a
        # finer line would be one more that can be wrong.
        _say(sys.stderr, [f"interrupted: {UNKNOWN if fate.sent else NOTHING_WRITTEN}"])
        return EXIT_INTERRUPTED
    except Stopped as stopped:
        _say(sys.stderr, stopped.lines)
        return stopped.code
    except Damaged as damaged:
        _say(
            sys.stderr,
            [f"data directory {data}: audit.log can't be followed: {damaged}", *fate.lines()],
        )
        return EXIT_REFUSED
    except OSError as error:
        # `strerror` is there: the system's errors have a number and its text, and `following`
        # makes its own of a number and a text too.
        _say(sys.stderr, [f"data directory {data}: {error.strerror}", *fate.lines()])
        # The path as it was given cannot work: 2, as for every command. Else the disk.
        unusable = isinstance(error, FileNotFoundError | NotADirectoryError | PermissionError)
        return EXIT_USAGE if unusable else EXIT_SOFTWARE
