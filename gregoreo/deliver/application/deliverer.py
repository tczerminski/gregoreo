"""`Deliverer`, `deliver`'s use case: follow the audit, hand each owed notification
to the sink, in order (docs/adr/0065).

Why the audit and not the WAL's tail: `ingest` writes the audit after each
WAL write and before acknowledging it, so the audit does not lag, and it
already holds each notification readable on its own (labels, not series
IDs). The WAL holds a sample's decisions (ADR 0049), but not every
notification: a config's announcements, a dropped series' closings and
`CheckRemoved` are derived by `ingest` and written to the audit only, and
a decision in the WAL would need its series' labels resolved from the
definitions. Once a planned `audit` process makes the audit lag, `deliver`
moves to the WAL's tail.

Why resume from the sink (`sink.last_position()`): the sink already holds
what was handed on, so it can say where to go on. Options were a cursor
file (a stateful file of its own, ADR 0018), `Delivered` facts read back
from the log (needs the ingest port to take them, which it does not yet), or
journaling all that the audit owes at every start (a duplicate of every
notification at every start, as nothing reports one delivered). A sink that
cannot read its own output back (a chat, mail) needs the ingest port and
`Delivered`.

Why fail-stop: a sink that failed may or may not hold the notification
(a journal line written, its sync failed), and handing on the next one
would put a gap or a reordering in what the sink holds. So the error
propagates at once, the machine is FAILED, and the remedy is a restart,
which resumes from what the sink holds (at least once). Damage in the
audit is the same: what came before it was notified, nothing after it is
trusted. What would change this: a sink that can report exactly what it
holds after a failure, which would let a retry go on in-process.
"""

from enum import Enum
from types import MappingProxyType

from gregoreo.deliver.application.ports import AuditSource, NotificationSink
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import step
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.owed import AuditedNotification, Owed, audited


class AuditDamaged(Exception):
    """The audit cannot be followed past a point: the source's `problem`."""


class Deliverer:
    """Follows an `AuditSource` into a `NotificationSink`, resuming after what it holds.

    A finite state machine, `Deliverer.State`. It hands on what is owed (`Owed`,
    folded from the audit) after the position its sink held at start (`after`);
    the source never repeats a write, so later polls need no other guard. It is
    built only once its sink is open, so it starts in RESUMING; STOPPED and
    FAILED are final.
    """

    # Why the machine's types live inside the class (ADR 0066): they are this
    # object's state and nothing else's, so a reader finds the lifecycle where
    # the object is, and the name says whose state it is (`Deliverer.State`).
    class State(Enum):
        RESUMING = "resuming"
        FOLLOWING = "following"
        STOPPED = "stopped"
        FAILED = "failed"

    class Event(Enum):
        POLLED = "polled"
        STOP_ASKED = "stop_asked"
        FAILED = "failed"

    TRANSITIONS = MappingProxyType(
        {
            (State.RESUMING, Event.POLLED): State.FOLLOWING,
            (State.FOLLOWING, Event.POLLED): State.FOLLOWING,
            (State.RESUMING, Event.STOP_ASKED): State.STOPPED,
            (State.FOLLOWING, Event.STOP_ASKED): State.STOPPED,
            (State.RESUMING, Event.FAILED): State.FAILED,
            (State.FOLLOWING, Event.FAILED): State.FAILED,
        }
    )

    def __init__(self, source: AuditSource, sink: NotificationSink) -> None:
        self._source = source
        self._sink = sink
        self._after = sink.last_position()
        # Each with where it was read. Empty between polls: what the sink holds is
        # delivered as far as `deliver` goes (`poll`).
        self._owed = Owed[tuple[AuditPosition, AuditedNotification]]()
        self._state = Deliverer.State.RESUMING

    @property
    def state(self) -> Deliverer.State:
        return self._state

    def poll(self) -> int:
        """Read the audit once and notify what is owed; how many were notified.

        Raises `AuditDamaged` once the source has a problem (after what came
        before it was notified), the sink's error as it is, and
        `IllegalTransition`, calling nothing, once stopped or failed.
        """

        def _fold(position: AuditPosition, entry: AuditEntry) -> None:
            audited(self._owed, entry, lambda told: (position, told))

        # Stepped first, kept until the poll is done: a final state refuses
        # before the source or the sink is called.
        polled = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.POLLED)
        count = 0
        # Fail-stop on both sides: a source whose poll raises is no poll, and
        # a sink that raises may or may not hold its notification. Either
        # error steps FAILED and propagates as it is; the remedy is a restart,
        # which resumes from the sink. Options for the source were retrying in
        # place (a loop the use case would own, with a policy to tune) or this.
        # `AuditFollower` already keeps what it can judge (an OSError is a
        # doubt it retries, damage a `problem`), so what is raised here is an
        # error no port promised to handle.
        try:
            # The whole poll first: a closing, a quarantine or a `Delivered` later in
            # it may take a notification off what is owed. Options were handing on
            # entry by entry (a `deliver` that was down for an hour would tell every
            # alert of a check removed since) or this. What an earlier poll handed on
            # is not taken back.
            #
            # Only what lies after the sink's position: nothing decided before it is
            # handed on, so whether it is still owed does not matter.
            for position, entry in self._source.poll():
                if self._after is None or position > self._after:
                    _fold(position, entry)
            # What the sink holds is owed no more here. The audit owes it until a
            # `Delivered` names it, and nothing reports one yet. Options were keeping
            # it owed as the audit does (every notification there ever was, walked
            # over at each poll, with a mark of where the last one ended) or this. A
            # `Delivered` that names it later is passed over, as `audited` does.
            for name, (position, notification) in [*self._owed]:
                self._sink.notify(notification, position)
                self._owed.delivered(name)
                count += 1
        except Exception:
            self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.FAILED)
            raise
        self._state = polled
        if (problem := self._source.problem) is not None:
            self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.FAILED)
            raise AuditDamaged(problem)
        return count

    def stop(self) -> None:
        """Stop following: no poll after this one."""
        self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.STOP_ASKED)
