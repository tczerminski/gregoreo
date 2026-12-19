"""In-memory fakes of `deliver`'s two ports: `ScriptedAuditSource` (AuditSource)
and `MemorySink` (NotificationSink).

Each fails exactly as its real adapter does, which the contract suites
(tests/test_audit_source_contract.py, tests/test_notification_sink_contract.py)
pin by running the same tests on the fake and on the adapter:

- `FollowedAudit` returns only whole writes, and once the follower believes
  damage, `problem` stays set and every later poll returns nothing. The
  fake's `problem_after` sets `problem` once that many polls have returned.
- `Journal` writes a line, then syncs it. A sync that fails leaves the line
  whole in the file, raises the `OSError`, and refuses every later
  `notify` (its tail stays unsynced) until it is reopened; a reopened
  journal reports the failed line as its last position. The fake's
  `fail_after` does the same at the notify it names.
"""

import errno

from gregoreo.deliver.domain.lifecycle import IllegalTransition
from gregoreo.deliver.domain.owed import AuditedNotification, AuditPosition
from gregoreo.facts.domain import DeliveryRestored, Labels
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveryRestoredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.checks.base import Alert, Cause

SCRIPTED_PROBLEM = "audit.log damaged (scripted)"


class ScriptedAuditSource:
    """An AuditSource that returns `polls` one by one, then nothing.

    `polls` is kept, not copied: a test may append the next poll's entries to
    it between two polls. `problem_after`, a public attribute a test may set
    later too: `problem` is set once that many polls have returned, and from
    then on a poll returns nothing, as a follower that believed damage.
    `polled` counts the calls of `poll`.
    """

    def __init__(
        self,
        polls: list[list[tuple[AuditPosition, AuditEntry]]],
        problem_after: int | None = None,
    ) -> None:
        self.polls = polls
        self.problem_after = problem_after
        self.polled = 0
        self._next = 0

    @property
    def problem(self) -> str | None:
        if self.problem_after is not None and self.polled >= self.problem_after:
            return SCRIPTED_PROBLEM
        return None

    def poll(self) -> list[tuple[AuditPosition, AuditEntry]]:
        stopped = self.problem is not None
        self.polled += 1
        if stopped or self._next >= len(self.polls):
            return []
        self._next += 1
        return list(self.polls[self._next - 1])


class MemorySink:
    """A NotificationSink that keeps `lines`, the notifications it holds, in order.

    Re-created from another's `lines`, it is that sink reopened. `fail_after`,
    when set: that many more notifies succeed, and the next one keeps its
    line and raises `OSError(EIO)`, as a journal whose sync failed; from then
    on every notify raises `IllegalTransition` and keeps nothing.
    """

    def __init__(
        self, lines: list[tuple[AuditPosition, AuditedNotification]] | None = None
    ) -> None:
        self.lines = list(lines or [])
        self.fail_after: int | None = None
        self._unsynced = False

    def last_position(self) -> AuditPosition | None:
        return self.lines[-1][0] if self.lines else None

    def notify(self, notification: AuditedNotification, position: AuditPosition) -> None:
        if self._unsynced:
            raise IllegalTransition("the last line was never synced")
        self.lines.append((position, notification))
        if self.fail_after is not None:
            if self.fail_after == 0:
                self._unsynced = True
                self.fail_after = None
                raise OSError(errno.EIO, "Input/output error")
            self.fail_after -= 1


# --- entries, as the audit holds them -------------------------------------------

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
        "943957419da6c4e1",
        group,
        other,
        to,
        1_000 + lsn,
        Cause.SAMPLE,
        DecidingSample(series, value),
        None,
    )


def removal(lsn: int, check: str = "hot") -> CheckRemovedEntry:
    return CheckRemovedEntry(lsn, check, "943957419da6c4e1")


def unowed(lsn: int) -> DeliveryRestoredEntry:
    """An audit entry that is no notification."""
    return DeliveryRestoredEntry(lsn, DeliveryRestored(lsn))
