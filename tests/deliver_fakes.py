"""In-memory fakes of `deliver`'s ports: `ScriptedAuditSource` (AuditSource),
`MemorySink` (NotificationSink) and `MemoryReports` (Reports).

Each fails exactly as its real adapter does, which the contract suites
(tests/test_audit_source_contract.py, tests/test_notification_sink_contract.py,
tests/test_reports_contract.py) pin by running the same tests on the fake and on the adapter:

- `FollowedAudit` returns only whole writes, and once the follower believes
  damage, `problem` stays set and every later poll returns nothing. The
  fake's `problem_after` sets `problem` once that many polls have returned. A poll that
  could not read to the end returns what it had, and says so in `doubt`: the fake's `doubts`.
- `Journal` writes a line, then syncs it. A sync that fails leaves the line
  whole in the file, raises the `OSError`, and refuses every later
  `notify` (its tail stays unsynced) until it is reopened. A write that fails
  partway leaves half a line (no notification), raises, and refuses the
  same way; reopened, the half line is sealed. The fake's `fail_after` does either at the notify it names,
  `fails` saying which (`WriteFailure` is the hook that makes a journal's
  write fail).
- A source whose `poll` raises (an `OSError` reading audit.log) propagates
  it; the fake's `raises` does that at its next poll.
- `PortReports` encodes each frame, so one the page has no room for is a ValueError; it
  gives False for whatever is no acknowledgement, and raises `Blamed`.
"""

import builtins
import errno
from collections import deque
from collections.abc import Callable, Sequence
from typing import IO, Any

from gregoreo.deliver.application.ports import Blamed
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.facts.domain import DeliveryRestored, Labels
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveryRestoredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause
from gregoreo.facts.domain.delivery import NotificationName, Receipt
from gregoreo.facts.domain.owed import AuditedNotification
from gregoreo.facts.domain.port import Refusal, ReportedDelivered, ReportedDeliveryFailed
from gregoreo.facts.infrastructure.port_codec import encode

RECEIPT = Receipt("alice", "pager", "+48 600", "m-1")
SCRIPTED_PROBLEM = "audit.log damaged (scripted)"


class ScriptedAuditSource:
    """An AuditSource that returns `polls` one by one, then nothing.

    `polls` is kept, not copied: a test may append the next poll's entries to
    it between two polls. `problem_after`, a public attribute a test may set
    later too: `problem` is set once that many polls have returned, and from
    then on a poll returns nothing, as a follower that believed damage.
    `raises`, when set, is raised by the next poll (once), which returns
    nothing and consumes no scripted poll. `polled` counts the calls of
    `poll`, a raising one included. `doubts` is what the next polls leave as `doubt`, in
    turn, and None once it is used up.
    """

    def __init__(
        self,
        polls: list[list[tuple[AuditPosition, AuditEntry]]],
        problem_after: int | None = None,
        doubts: Sequence[str | None] = (),
    ) -> None:
        self.polls = polls
        self.problem_after = problem_after
        self.raises: Exception | None = None
        self.polled = 0
        self.doubts = deque(doubts)
        self._doubt: str | None = None
        self._next = 0

    @property
    def problem(self) -> str | None:
        if self.problem_after is not None and self.polled >= self.problem_after:
            return SCRIPTED_PROBLEM
        return None

    @property
    def doubt(self) -> str | None:
        return self._doubt

    def poll(self) -> list[tuple[AuditPosition, AuditEntry]]:
        stopped = self.problem is not None
        self.polled += 1
        if self.raises is not None:
            raised, self.raises = self.raises, None
            raise raised
        self._doubt = self.doubts.popleft() if self.doubts else None
        if stopped or self._next >= len(self.polls):
            return []
        self._next += 1
        return list(self.polls[self._next - 1])


class MemorySink:
    """A NotificationSink that keeps `lines`, the notifications it holds, in order.

    Re-created from another's `lines`, it is that sink reopened. `fail_after`,
    when set: that many more notifies succeed, and the next one fails. With
    `fails` "sync" (the default) it keeps its line and raises `OSError(EIO)`,
    as a journal whose sync failed; with "write" it keeps nothing and raises
    `OSError(ENOSPC)`, as a journal whose write stopped partway (half a line
    is no notification). From then on every notify raises
    `IllegalTransition` and keeps nothing.

    `receipts` is what each notify gives, `sending` what happens while it sends.
    """

    def __init__(
        self, lines: list[tuple[AuditPosition, AuditedNotification]] | None = None
    ) -> None:
        self.lines = list(lines or [])
        self.fail_after: int | None = None
        self.fails = "sync"
        self.receipts: Sequence[Receipt] = (RECEIPT,)
        self.sending: Callable[[], object] = lambda: None
        self._unsynced = False

    def notify(
        self, notification: AuditedNotification, position: AuditPosition
    ) -> Sequence[Receipt]:
        self.sending()
        if self._unsynced:
            raise IllegalTransition("the last line was never synced")
        if self.fail_after == 0:
            self._unsynced = True
            self.fail_after = None
            if self.fails == "write":
                raise OSError(errno.ENOSPC, "No space left on device")
            self.lines.append((position, notification))
            raise OSError(errno.EIO, "Input/output error")
        self.lines.append((position, notification))
        if self.fail_after is not None:
            self.fail_after -= 1
        return self.receipts


type Report = ReportedDelivered | ReportedDeliveryFailed
type Answer = Sequence[Refusal] | Blamed | None


def reported(frame: Report) -> list[NotificationName]:
    """The names `frame` tells of, in its order."""
    reports = frame.deliveries if isinstance(frame, ReportedDelivered) else frame.failures
    return [report.name for report in reports]


class MemoryReports:
    """Reports to an `ingest` that gives `answers` in turn, then takes everything.

    An answer is the refusals of an acknowledgement, None for none, or a `Blamed` to raise.
    While `away`, nothing is acknowledged and no answer is used up. `frames` are those it was
    given, each try of one counted."""

    def __init__(self, *answers: Answer) -> None:
        self.answers = deque(answers)
        self.away = False
        self.frames: list[Report] = []

    @property
    def told(self) -> list[list[NotificationName]]:
        return [reported(frame) for frame in self.frames]

    def settle(self, frame: Report) -> bool:
        assert reported(frame), "a frame that reports nothing"
        encode(frame)  # ValueError for what no frame can hold
        self.frames.append(frame)
        if self.away:
            return False
        answer = self.answers.popleft() if self.answers else ()
        if isinstance(answer, Blamed):
            raise answer
        return answer is not None


class WallClock:
    """`deliver`'s clock, ms, which stands where a test puts it."""

    def __init__(self, now: int = 5_000) -> None:
        self.now = now

    def __call__(self) -> int:
        return self.now


JOURNAL_OPEN = "gregoreo.deliver.adapters.journal.journal.open"
"""The name the journal module opens its file by: `WriteFailure.open` goes there
(monkeypatch.setattr(JOURNAL_OPEN, hook.open, raising=False))."""


class WriteFailure:
    """A hook on the journal's `open`: while `armed`, the next `write` writes the
    first half of its bytes (flushed, so they are in the file), then raises
    `OSError(ENOSPC)`, as a disk that filled up mid-line. `written` is what that
    write left in the file."""

    def __init__(self) -> None:
        self.armed = False
        self.written = b""

    def open(self, *args: Any, **kwargs: Any) -> _HalfWriting:
        return _HalfWriting(builtins.open(*args, **kwargs), self)


class _HalfWriting:
    def __init__(self, file: IO[Any], hook: WriteFailure) -> None:
        self._file = file
        self._hook = hook

    def write(self, data: bytes) -> int:
        if not self._hook.armed:
            return self._file.write(data)
        self._hook.armed = False
        self._hook.written = bytes(data[: len(data) // 2])
        self._file.write(self._hook.written)
        self._file.flush()
        raise OSError(errno.ENOSPC, "No space left on device")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._file, name)


# --- entries, as the audit holds them -------------------------------------------

VERSION = "943957419da6c4e1"
TEMP_A = Labels.of({"__name__": "temp", "host": "a"})
NO_GROUP = Labels.of({})


def transition(
    lsn: int,
    to: Alert.State = Alert.State.FIRING,
    *,
    value: float = 0.95,
    series: Labels = TEMP_A,
    group: Labels = NO_GROUP,
    check: str = "hot",
) -> TransitionEntry:
    """An alert's transition a sample decided, to `to` from the other state."""
    other = Alert.State.OK if to is Alert.State.FIRING else Alert.State.FIRING
    return TransitionEntry(
        lsn,
        check,
        VERSION,
        group,
        other,
        to,
        1_000 + lsn,
        Cause.SAMPLE,
        DecidingSample(series, value),
        None,
    )


def removal(lsn: int, check: str = "hot") -> CheckRemovedEntry:
    return CheckRemovedEntry(lsn, check, VERSION, 1_000 + lsn)


def unowed(lsn: int) -> DeliveryRestoredEntry:
    """An audit entry that is no notification."""
    return DeliveryRestoredEntry(lsn, DeliveryRestored(lsn))
