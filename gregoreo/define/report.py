"""A person's decisions about checks, reported to `ingest` as one bundle.

It follows the page of the port, gregoreo/facts/docs/port.md ("What a client does after a
refused bundle, or none"), and knows nothing else of `ingest`. What has to hold: a decision of
somebody else's is never undone in silence, and "nothing was written" is never said of a
bundle that may have been (docs/adr/0090).
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from itertools import accumulate
from pathlib import Path

from gregoreo.define.exchange import (
    EXIT_TEMPFAIL,
    NOTHING_WRITTEN,
    Allowance,
    Answer,
    Fate,
    Stopped,
    exchange,
)
from gregoreo.define.in_force import Damaged, NoLog, Reading, check_in
from gregoreo.facts.domain.audit import CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.bundle import MAX_BUNDLE_REPORTS, Accepted, Bundle, BundleRefusal
from gregoreo.facts.domain.checks.definition import version_of
from gregoreo.facts.domain.port import MAX_LENGTH, RefusalCode

EXIT_REFUSED = 65  # sysexits.h EX_DATAERR: what was asked for cannot be done as things are
TRIES = 3  # bundles, each of a new reading: the page's number

# The bytes of BUNDLE without its reports, and of a report without its content: the page's
# tables. The option was to encode the bundle and see it refused, which says that it is too
# large and not how many of its reports would fit.
_BUNDLE_SIZE = 28
_REPORT_SIZE = 11


@dataclass(frozen=True)
class Asked:
    """What a person decided about one check: its canonical `definition`, or None to remove it.

    `given` is how the person named it, a file's path or the check's name. Every line about
    it begins so: its place in the bundle is something nobody chose.
    """

    given: str
    check: str
    definition: bytes | None


def report(
    asked: Sequence[Asked],
    read: Callable[[], Reading],
    data: Path,
    socket: Path,
    clock: Callable[[], float],
    sleep: Callable[[float], object],
    fate: Fate,
) -> tuple[list[str], list[str]]:
    """Have `ingest` write all that is `asked` or nothing: definitions only or removals only,
    each about another check. `read` reads the audit in `data`, again at each call.

    The lines to print: one for each, and one for each of their checks that is quarantined.
    Stopped when nothing came of it; Damaged and OSError are `read`'s, and `fate` has then
    what became of the bundle.
    """
    checks = {one.check for one in asked}
    what = "removals" if asked[0].definition is None else "definitions"

    # The first reading, and what is wrong already without asking `ingest`.
    def _first_reading() -> Reading:
        for_a_log = Allowance(clock, sleep)
        while True:
            try:
                return read()
            except NoLog:  # an `ingest` that was started a moment ago is making it
                if not for_a_log.pause():
                    raise Stopped(
                        EXIT_TEMPFAIL,
                        f"data directory {data}: no log there after {for_a_log.SECONDS} s,"
                        " nothing was sent; start `ingest` on it and run the command again",
                    ) from None

    reading = _first_reading()
    missing = [
        f"{one.given}: no check of this name is in force"
        for one in asked
        if one.definition is None and one.check not in reading.in_force
    ]
    if missing:
        # `ingest` would accept it, as what it asks for is so already. Refused here: a name
        # mistyped would be told as removed, while the check that was meant runs on.
        raise Stopped(
            EXIT_REFUSED,
            *missing,
            "nothing was sent; `gregoreo checks list` shows each check as NAME@VERSION",
        )
    contents = [one.check.encode() if one.definition is None else one.definition for one in asked]
    sizes = accumulate((_REPORT_SIZE + len(content) for content in contents), initial=_BUNDLE_SIZE)
    most = min(sum(size <= MAX_LENGTH for size in sizes) - 1, MAX_BUNDLE_REPORTS)
    if most < len(asked):
        # "At most": whether those fit a record of the log only `ingest` can say. Never
        # divided here, as one command is all or nothing.
        raise Stopped(
            EXIT_REFUSED,
            f"{len(asked)} {what} do not fit one bundle: at most the first {most} do; divide them",
            "nothing was sent",
        )
    # Of a check to remove, the one that was read. A later reading is used only when it has
    # no news of these checks, so it has the same ones.
    identities = [
        reading.in_force[one.check].event.identity
        if one.definition is None
        else f"{one.check}@{version_of(one.definition)}"
        for one in asked
    ]

    # `_bundle` and `_done` are of the reading in hand: the loop below takes a new one only
    # after a refusal.
    def _bundle() -> Bundle:
        def _report(one: Asked, content: bytes) -> Bundle.Report:
            kind = Bundle.FactKind
            held = reading.in_force.get(one.check)
            return Bundle.Report(
                kind.CHECK_REMOVED if one.definition is None else kind.CHECK_DEFINED,
                0 if held is None else held.lsn,
                content,
            )

        return Bundle(
            reading.log_id, reading.up_to, tuple(map(_report, asked, contents, strict=True))
        )

    # What is printed of each answer.
    def _done(answer: Answer, lsns: Sequence[int]) -> tuple[list[str], list[str]]:
        # A line says what the fact at its LSN did, and that fact may be somebody else's, who
        # came to the same definition by another way since the reading. So it goes by the audit
        # read after the answer. `ingest` has accepted the bundle whatever became of the audit
        # since: without it a line names no more than the LSN.
        try:
            after = read()
        except OSError, Damaged:
            replaced: Mapping[int, str] = {}
            removals: dict[str, CheckRemovedEntry] = {}
        else:
            replaced = after.replaced
            # `ingest` answers 0 for a removal of what is gone: a try whose answer was lost
            # removed it, or somebody else did. Then only the audit has the LSN.
            news = after.news(reading.up_to, checks)
            removals = {one.check: one for one in news if isinstance(one, CheckRemovedEntry)}

        def _line(one: Asked, identity: str, lsn: int) -> str:
            if one.definition is None:
                if lsn != 0:
                    return f"removed {identity} at LSN {lsn}"
                if one.check not in removals:
                    return f"removed {identity}"
                entry = removals[one.check]
                return f"removed {entry.check}@{entry.version} at LSN {entry.lsn}"
            held = reading.in_force.get(one.check)
            if held is not None and held.lsn == lsn:
                return f"unchanged {identity} at LSN {lsn}"
            if lsn in replaced:
                return f"redefined {identity} at LSN {lsn}, in place of {replaced[lsn]}"
            return f"defined {identity} at LSN {lsn}"

        quarantined = [
            f"quarantined {problem.subject}: {problem.error.type}: {problem.error.message};"
            " it judges nothing until it is redefined or removed"
            for problem in answer.problems
            if problem.kind == "check_quarantined" and problem.subject in identities
        ]
        return list(map(_line, asked, identities, lsns, strict=True)), quarantined

    def _reason(refusal: BundleRefusal) -> str:
        if refusal.code == RefusalCode.TOO_LARGE:
            return (
                f"{len(asked)} {what} do not fit one bundle:"
                f" the first {refusal.place - 1} do; divide them"
            )
        given = asked[refusal.place - 1].given
        return f"{given}: {refusal.text or f'refused with code {refusal.code}'}"

    def _changed(one: Asked, last: CheckDefinedEntry | CheckRemovedEntry) -> str:
        now = (
            f"{last.defined.identity} is in force, defined at LSN {last.lsn}"
            if isinstance(last, CheckDefinedEntry)
            else f"{last.check}@{last.version} was removed at LSN {last.lsn}"
        )
        return f"{one.given}: check {one.check!r} was changed meanwhile: {now}"

    # The tries. Each reports a bundle of its own reading. The time for `ingest` begins here:
    # an audit is read as long as it takes, a second or more for a long one, and that is no
    # silence of `ingest`.
    allowance = Allowance(clock, sleep)
    reasons: list[str] = []
    for _ in range(TRIES):
        answer = exchange(_bundle(), identities, socket, allowance, fate)
        if isinstance(answer.said, Accepted):
            return _done(answer, answer.said.lsns)
        reasons = [_reason(refusal) for refusal in answer.said.refusals]
        codes = {refusal.code for refusal in answer.said.refusals}
        # A refusal is of the last try. One before it may have been written, and then changed.
        written = fate.told()
        if RefusalCode.ANOTHER_LOG in codes:
            advice = f"is {data} the data directory of the `ingest` at {socket}?"
            raise Stopped(EXIT_REFUSED, *reasons, advice, written)
        if codes - {RefusalCode.ANOTHER_IN_FORCE, RefusalCode.ENDED_SINCE_READ}:
            raise Stopped(EXIT_REFUSED, *reasons, written)
        # Somebody did something since the reading. `ingest` writes the audit before it
        # answers, so a new reading has it, and it is about these checks or it is not.
        again = read()
        last = {check_in(entry): entry for entry in again.news(reading.up_to, checks)}
        if last:
            # A person decides which holds. To go on from the new LSN would undo the change.
            raise Stopped(
                EXIT_REFUSED,
                *(_changed(one, last[one.check]) for one in asked if one.check in last),
                written,
                "run the command again if it is still wanted",
            )
        reading = again
    # No news of these checks after the last refusal, so no earlier try was written either.
    raise Stopped(
        EXIT_REFUSED,
        *reasons,
        f"refused {TRIES} times, each time over something else's end; run the command again",
        NOTHING_WRITTEN,
    )
