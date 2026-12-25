"""`Deliverer`, `deliver`'s use case: follow the audit, hand each owed notification
to the sink, in order, and report to `ingest` what went out (docs/adr/0065, docs/adr/0083).

Why the audit and not the WAL's tail: `ingest` writes the audit after each
WAL write and before acknowledging it, so the audit does not lag, and it
already holds each notification readable on its own (labels, not series
IDs). The WAL holds a sample's decisions (ADR 0049), but not every
notification: a config's announcements, a dropped series' closings and
`CheckRemoved` are derived by `ingest` and written to the audit only, and
a decision in the WAL would need its series' labels resolved from the
definitions. Once a planned `audit` process makes the audit lag, `deliver`
moves to the WAL's tail.

Why a start goes on from what the audit says is owed, and from nothing else: a
notification that was reported is in the audit as `Delivered`, whatever the
sink holds or can say. Options were the sink's own last position (it skips what
was superseded or failed before it, a sink like a chat cannot be asked, and a
lost journal would tell everything again), a cursor file (a second truth beside
the log, ADR 0018) or this. Cost: a start folds the whole audit, in time linear in its size and
with only what is owed in memory.

Why send first and report after: a report says that a notification went out. Options
were asking `ingest` before each send (with `ingest` dead, the last alerts it decided,
those most worth telling, would be withheld) or this. Cost: delivery is at least once.
A `deliver` that dies between the two tells the same portion again, and with `ingest`
away it does so at each start. One portion at a time bounds that.

Why fail-stop: a sink that failed may or may not hold the notification
(a journal line written, its sync failed), and handing on the next one
would put a gap or a reordering in what the sink holds. So `ingest` hears of
it, the error propagates, the machine is FAILED, and the remedy is a restart,
which goes on from the oldest owed. Damage in the
audit is the same: what came before it is told and reported, nothing after it is
trusted. What would change this: several receivers, of which one may fail
while the others go on.
"""

from collections.abc import Callable
from contextlib import suppress
from enum import Enum
from itertools import islice
from types import MappingProxyType

from gregoreo.deliver.application.ports import AuditSource, NotificationSink, Reports
from gregoreo.deliver.domain.audit_position import AuditPosition
from gregoreo.deliver.domain.lifecycle import step
from gregoreo.deliver.domain.portion import (
    MOST_RECEIPTS,
    MOST_RECEIPTS_BYTES,
    size_of,
    size_of_failure,
)
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.delivery import ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.events import ErrorValue
from gregoreo.facts.domain.owed import AuditedNotification, NotOwed, Owed, audited
from gregoreo.facts.domain.port import MAX_LENGTH, ReportedDelivered, ReportedDeliveryFailed

# The most notifications told before `ingest` has to have acknowledged them.
#
# It is what a crash can tell twice, and what `ingest` writes with one sync. Options were
# one (nothing but the last one twice, but a sync of `ingest` and a poll for each, so 5 a
# second), all that is owed (a crash in a storm tells the storm again) or this. What would
# change it: a sink that sends so slowly that 100 take minutes.
PORTION = 100

_FRAME = MAX_LENGTH - 4  # the bytes for facts in a frame, after its COUNT


class AuditDamaged(Exception):
    """The audit cannot be followed past a point: the source's `problem`."""


class Deliverer:
    """Hands what an `AuditSource` says is owed to a `NotificationSink`, and reports it.

    A finite state machine, `Deliverer.State`. What is owed is `Owed`, folded from the whole
    audit. What went out is in flight, and the state REPORTING, until `ingest` has
    acknowledged it; nothing more goes out before. It starts in RESUMING; STOPPED and FAILED
    are final.
    """

    # Why the machine's types live inside the class (ADR 0066): they are this
    # object's state and nothing else's, so a reader finds the lifecycle where
    # the object is, and the name says whose state it is (`Deliverer.State`).
    class State(Enum):
        RESUMING = "resuming"
        FOLLOWING = "following"
        REPORTING = "reporting"
        STOPPED = "stopped"
        FAILED = "failed"

    class Event(Enum):
        POLLED = "polled"
        TOLD = "told"
        ACKNOWLEDGED = "acknowledged"
        STOP_ASKED = "stop_asked"
        FAILED = "failed"

    TRANSITIONS = MappingProxyType(
        {
            (State.RESUMING, Event.POLLED): State.FOLLOWING,
            (State.FOLLOWING, Event.POLLED): State.FOLLOWING,
            (State.REPORTING, Event.POLLED): State.REPORTING,
            (State.FOLLOWING, Event.TOLD): State.REPORTING,
            (State.REPORTING, Event.ACKNOWLEDGED): State.FOLLOWING,
            (State.RESUMING, Event.STOP_ASKED): State.STOPPED,
            (State.FOLLOWING, Event.STOP_ASKED): State.STOPPED,
            (State.REPORTING, Event.STOP_ASKED): State.STOPPED,
            (State.RESUMING, Event.FAILED): State.FAILED,
            (State.FOLLOWING, Event.FAILED): State.FAILED,
            (State.REPORTING, Event.FAILED): State.FAILED,
        }
    )

    def __init__(
        self,
        source: AuditSource,
        sink: NotificationSink,
        reports: Reports,
        clock: Callable[[], int],  # wall clock, ms: it says when a notification went out
    ) -> None:
        self._source = source
        self._sink = sink
        self._reports = reports
        self._clock = clock
        self._owed = Owed[tuple[AuditPosition, AuditedNotification]]()
        self._in_flight = ReportedDelivered(())  # it means something in REPORTING only
        self._state = Deliverer.State.RESUMING

    @property
    def state(self) -> Deliverer.State:
        return self._state

    def poll(self) -> int:
        """Read the audit, then report what is in flight once more, or else hand on the next
        portion and report that; how many were handed on. While the source has a
        doubt nothing new is.

        Raises, FAILED from then on: the sink's or the source's error as it is, `Blamed`,
        and `AuditDamaged` for the source's problem, once all before it is told and
        acknowledged. `IllegalTransition`, calling nothing, once stopped or failed.
        """

        def fold(position: AuditPosition, entry: AuditEntry) -> None:
            audited(self._owed, entry, lambda told: (position, told))

        def report() -> None:
            """One try to have `ingest` settle what is in flight."""
            if not self._reports.settle(self._in_flight):
                return
            # Accepted or refused, it is done with in this run. `ingest` refuses what is not
            # owed (13) and what no record can hold (12). Options were telling a refused one
            # again (for ever, as a refusal is permanent), ending `deliver` (one such alert
            # would silence all the others) or this. Cost: the audit may never show it as
            # delivered, and then each start tells it once more.
            for one in self._in_flight.deliveries:
                # Not owed: the audit showed it delivered or superseded while it was in flight.
                with suppress(NotOwed):
                    self._owed.delivered(one.name)
            self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.ACKNOWLEDGED)

        def tell() -> int:
            """Hand the next portion to the sink, in order, and report it; how many went out."""
            went_out: list[ReportedDelivery] = []
            taken = 0  # the bytes of what went out, in its report

            def report_all() -> None:
                if taken > _FRAME:
                    # The first alone, with a name that no record of `ingest` holds either. There
                    # is no frame to send, and `ingest` would refuse it (12): done with, as one
                    # that it refused.
                    [alone] = went_out
                    self._owed.delivered(alone.name)
                elif went_out:
                    self._in_flight = ReportedDelivered(tuple(went_out))
                    self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.TOLD)
                    report()

            # The oldest owed, until the report might not hold one more. What a send gives is
            # known only after it, so each needs room for the most receipts. The first goes
            # out whatever its size. Options were keeping back one that may not fit (all that is
            # owed after it would wait for ever), passing over it (nobody would be told) or this.
            for name, (position, notification) in islice(self._owed, PORTION):
                if went_out and taken + size_of(name) + MOST_RECEIPTS_BYTES > _FRAME:
                    # Not passed over for a smaller one behind it: the end of an alert could
                    # then arrive before its start.
                    break
                try:
                    receipts = tuple(self._sink.notify(notification, position))
                    if len(receipts) > MOST_RECEIPTS:
                        raise ValueError(f"{len(receipts)} receipts, over {MOST_RECEIPTS}")
                except Exception as error:
                    failure = ReportedFailure(name, self._clock(), ErrorValue.of(error))
                    # What went out first: `ingest` closes the delivery problem at any delivery
                    # it accepts, so the failure has to be the last word. If the first is not
                    # acknowledged there is no second try: each may take the whole deadline,
                    # and the process is about to end. Nor is there one for a failure that fits
                    # no frame: the sink's error is what has to come out.
                    report_all()
                    if (
                        self._state is Deliverer.State.FOLLOWING
                        and size_of_failure(failure) <= _FRAME
                    ):
                        self._reports.settle(ReportedDeliveryFailed((failure,)))
                    raise
                went_out.append(ReportedDelivery(name, self._clock(), receipts))
                taken += size_of(name, receipts)
            report_all()
            return len(went_out)

        # Stepped first, kept until the audit is read: a final state refuses
        # before the source or the sink is called.
        polled = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.POLLED)
        told = 0
        # Fail-stop on every side: whatever raises here steps FAILED and propagates as it is.
        # Options for the source were retrying in
        # place (a loop the use case would own, with a policy to tune) or this.
        # `AuditFollower` already keeps what it can judge (an OSError is a
        # doubt it retries, damage a `problem`), so what is raised here is an
        # error no port promised to handle.
        try:
            # The whole poll first: a closing, a quarantine or a `Delivered` later in
            # it may take a notification off what is owed. Options were handing on
            # entry by entry (a start would tell every notification there ever was)
            # or this. What went out is not taken back, and is still reported. Each entry is
            # folded as it comes and not kept: the audit is never deleted, and a start reads
            # all of it.
            for position, entry in self._source.poll():
                fold(position, entry)
            # In doubt, this may be only the first part of the audit, with old alerts in it
            # while the `Delivered`s that name them stand further on. Options were telling what
            # is there (one failed read told old alerts again), ending at the first error (a
            # restart for one that the next poll does not meet) or waiting until it is read to
            # its end (this). Cost: while the error lasts alerts wait, and `deliver` does not
            # say so; `/status` is 503 once one has been owed for 60 s. While nothing is owed,
            # nothing waits.
            in_doubt = self._source.doubt is not None
            if not in_doubt:
                self._state = polled
            if self._state is Deliverer.State.REPORTING:
                # One try a poll, and nothing more goes out: with `ingest` away, what a
                # crash would tell twice stays one portion.
                report()
            elif not in_doubt:
                told = tell()
            # Only once nothing before the damage is left to tell or to report.
            if (
                self._source.problem is not None
                and self._state is Deliverer.State.FOLLOWING
                and not len(self._owed)
            ):
                raise AuditDamaged(self._source.problem)
        except Exception:
            self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.FAILED)
            raise
        return told

    def stop(self) -> None:
        """Stop following: no poll after this one. What is in flight is reported once more;
        unacknowledged, it is told again by the next start. `Blamed` as in `poll`."""
        if self._state is Deliverer.State.REPORTING:
            try:
                self._reports.settle(self._in_flight)
            except Exception:
                self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.FAILED)
                raise
        self._state = step(Deliverer.TRANSITIONS, self._state, Deliverer.Event.STOP_ASKED)
