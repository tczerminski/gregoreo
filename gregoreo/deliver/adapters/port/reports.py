"""`PortReports`: the `Reports` port as a stream of frames to `ingest`.

The rules are gregoreo/facts/docs/port.md's: "ACKNOWLEDGED", "STREAM_ENDED", "When the
stream ends". The socket and the bytes are facts' `PortConnection`, which the gateway uses
too. The exchange over it is alike in both and written in each: this one is about names, the
gateway's about ids (docs/adr/0083).
"""

from collections.abc import Callable

from gregoreo.deliver.application.ports import Blamed
from gregoreo.facts.domain.bundle import Accepted, Refused
from gregoreo.facts.domain.port import (
    BLAMING_CODES,
    Acknowledged,
    BadFrame,
    ReportedDelivered,
    ReportedDeliveryFailed,
    StreamEnded,
)
from gregoreo.facts.infrastructure.port_connection import PortConnection


class PortReports:
    """Settles reports on one stream to `ingest`, which it opens when it needs one.

    One frame is in flight, so whatever is read before its acknowledgement is about it, or
    about the state of `ingest`, for which `deliver` has no use: what is owed it knows from
    the audit.
    """

    def __init__(self, connect: Callable[[], PortConnection]) -> None:
        self._connect = connect
        self._connection: PortConnection | None = None
        self._reported = 0  # the number of the stream's last report settled

    def settle(self, frame: ReportedDelivered | ReportedDeliveryFailed) -> bool:
        reports = len(frame.deliveries if isinstance(frame, ReportedDelivered) else frame.failures)
        acknowledged = False
        try:
            # An `ingest` that was started again since the last frame costs no try.
            if self._connection is not None and self._connection.over():
                self.close()
            if self._connection is None:
                self._connection, self._reported = self._connect(), 0
            # After a send that failed, what `ingest` said before it closed is still there,
            # and may be that this frame is to blame. So it is read all the same.
            self._connection.send(frame)
            while not isinstance(heard := self._connection.receive(), Acknowledged):
                # The answers to a bundle are none to this frame: a bug on one side.
                if heard is None or isinstance(heard, Accepted | Refused):
                    return False
                if isinstance(heard, StreamEnded):
                    if heard.code in BLAMING_CODES:
                        raise Blamed(f"ingest ended the stream (code {heard.code}): {heard.text}")
                    return False
            # Each of these is a bug on one side, and no word on the frame.
            if (
                heard.up_to != self._reported + reports
                or heard.series
                or not all(1 <= refusal.place <= reports for refusal in heard.refused)
            ):
                return False
            self._reported = heard.up_to
            acknowledged = True
            return True
        except OSError, BadFrame:
            # No connection, no answer in time, or bytes that do not follow the page.
            return False
        finally:
            # Whatever the reason: a late acknowledgement would be read as the next frame's.
            if not acknowledged:
                self.close()

    def close(self) -> None:
        """End the stream, if there is one; `settle` would open another."""
        if self._connection is not None:
            connection, self._connection = self._connection, None
            connection.close()
