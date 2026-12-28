"""One bundle, sent to `ingest` until it is answered (gregoreo/facts/docs/port.md, "When the
stream ends" and "What a client does after a refused bundle, or none").
"""

from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from gregoreo.facts.domain.bundle import Accepted, Bundle, Refused
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    BLAMING_CODES,
    BadFrame,
    ProblemClosed,
    ProblemOpen,
    StreamEnded,
)
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.infrastructure.port_connection import PortConnection, connect

EXIT_SOFTWARE = 70  # sysexits.h EX_SOFTWARE
EXIT_TEMPFAIL = 75  # EX_TEMPFAIL: try again later

LOOK = "look with `gregoreo checks list` before running the command again"
UNKNOWN = f"not known whether it was written; {LOOK}"
NOTHING_WRITTEN = "nothing was written"


class Stopped(Exception):
    """The command ends here, with these lines on stderr and this exit code."""

    def __init__(self, code: int, *lines: str) -> None:
        super().__init__(*lines)
        self.code = code
        self.lines = lines


class Allowance:
    """The time a command has, from the moment this is made.

    One for the whole command, whatever it does with it. The option was a time for each try,
    as the port's other clients have: with tries that repeat, nobody could say when the
    command gives up.
    """

    # Seconds. As long as the port's other clients wait for one answer. A bundle takes
    # `ingest` a step for each pair of a new check and a series: 0.4 s for one check of 100,000
    # series, and 8 to 14 s for 257 that each take all of 10,000 (docs/bench/checks-cost.md).
    # So a bundle of the second kind can end as "not known". The option was to wait longer,
    # and leave a person before a silent terminal whenever `ingest` is down.
    SECONDS = 10
    # Between two tries, always the same. The port's page has a client that never gives up
    # wait longer each time. This one is gone after a hundred cheap connects at most.
    PAUSE = 0.1

    def __init__(self, clock: Callable[[], float], sleep: Callable[[float], object]) -> None:
        self.clock = clock
        self._sleep = sleep
        self._end = clock() + self.SECONDS

    def left(self) -> float:
        return self._end - self.clock()

    def pause(self) -> bool:
        """Wait a little before the next try; False, at once, if the time would then be over."""
        if self.left() < self.PAUSE:
            return False
        self._sleep(self.PAUSE)
        return True


@dataclass(frozen=True)
class Answer:
    """What `ingest` said to a bundle, and the `problems` open as it said so. `repeated`: an
    earlier try of the same bundle got no answer, so it may have been written by that one."""

    said: Accepted | Refused
    problems: tuple[Problem, ...]
    repeated: bool


def exchange(
    bundle: Bundle, identities: Sequence[str], socket: Path, allowance: Allowance
) -> Answer:
    """The answer of the `ingest` at `socket` to `bundle`, which is about the checks
    `identities`; Stopped when there is none.

    The identical bundle goes out on each new connection, never one of a new reading. That
    one would name the LSNs of what others did meanwhile, pass, and undo it (docs/adr/0088).
    """
    count, named = len(bundle.reports), ", ".join(identities)

    def _no_answer(why: str) -> Stopped:
        return Stopped(EXIT_TEMPFAIL, f"socket {socket}: no answer ({why}) for {named}: {UNKNOWN}")

    def _is_to_the_bundle(said: Accepted | Refused) -> bool:
        """What the page has a client count. It is the first and only bundle of its stream."""
        if isinstance(said, Accepted):
            return said.up_to == count == len(said.lsns)
        return said.up_to == count and all(1 <= one.place <= count for one in said.refusals)

    def _heard(connection: PortConnection) -> Answer | str:
        """The answer, or how the stream ended without one."""
        problems: dict[int, Problem] = {}
        # Read also after a send that failed: what `ingest` said before it closed is there.
        connection.send(bundle)
        while True:
            match connection.receive():
                case ProblemOpen(problem):
                    problems[problem.id] = problem
                case ProblemClosed(fact):
                    problems.pop(fact, None)
                case Owed.Summary():
                    pass
                case Accepted() | Refused() as said if _is_to_the_bundle(said):
                    return Answer(said, tuple(problems.values()), ended is not None)
                case StreamEnded(code, text) if code in BLAMING_CODES:
                    # It would end the next stream in the same way.
                    raise Stopped(
                        EXIT_SOFTWARE,
                        f"socket {socket}: `ingest` cannot read the bundle of {named}: {text}",
                        f"{NOTHING_WRITTEN}; this is a bug, or two versions of gregoreo",
                    )
                case StreamEnded(_, text):
                    return f"the stream ended: {text}"
                case None:
                    return "the stream ended"
                case _:  # a bug on one side, which the next try would meet again
                    raise _no_answer("its answer is not one to this bundle")

    ended: str | None = None  # how the last stream that the bundle went out on ended
    not_reached = "the time was over before the first try"
    while (left := allowance.left()) > 0:
        try:
            connection = connect(socket, left, clock=allowance.clock)
        except OSError as error:
            not_reached = error.strerror or str(error)
        else:
            with closing(connection):
                try:
                    heard = _heard(connection)
                except TimeoutError:
                    raise _no_answer(f"none within {allowance.SECONDS} s") from None
                except BadFrame as error:
                    raise _no_answer(f"its answer cannot be read: {error}") from None
            if isinstance(heard, Answer):
                return heard
            ended = heard
        if not allowance.pause():
            break
    if ended is not None:
        raise _no_answer(ended)
    raise Stopped(
        EXIT_TEMPFAIL,
        f"socket {socket}: `ingest` was not reached within {allowance.SECONDS} s"
        f" ({not_reached}); {NOTHING_WRITTEN}; start `ingest` and run the command again",
    )
