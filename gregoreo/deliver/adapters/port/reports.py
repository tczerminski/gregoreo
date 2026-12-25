"""`PortReports`: the `Reports` port as a stream of frames to `ingest`.

The rules are gregoreo/facts/docs/port.md's: "ACKNOWLEDGED", "STREAM_ENDED", "When the
stream ends". The socket and the bytes are facts' `PortConnection`, which the gateway uses
too. The exchange over it is alike in both and written in each: this one is about names, the
gateway's about ids (docs/adr/0083).
"""

from collections.abc import Callable, Sequence

from gregoreo.deliver.application.ports import Blamed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    EndCode,
    Refusal,
    ReportedDelivered,
    ReportedDeliveryFailed,
    StreamEnded,
)
from gregoreo.facts.infrastructure.port_connection import PortConnection

# The ends that are about the frame in hand. Any other code, known or not, is about none.
_BLAMES = (EndCode.UNKNOWN_KIND, EndCode.TOO_LONG, EndCode.BAD_BODY)


class PortReports:
    """Settles reports on one stream to `ingest`, which it opens when it needs one.

    One frame is in flight, so whatever is read before its acknowledgement is about it, or
    about the state of `ingest`, for which `deliver` has no use: what is owed it knows from
    the audit.
    """

    def __init__(self, connect: Callable[[], PortConnection]) -> None:
        self._connect = connect
        self._connection: PortConnection | None = None
        self._reported = 0  # the number of the stream's last fact settled

    def settle(self, frame: ReportedDelivered | ReportedDeliveryFailed) -> Sequence[Refusal] | None:
        facts = len(frame.deliveries if isinstance(frame, ReportedDelivered) else frame.failures)
        acknowledged = False
        try:
            # An `ingest` that was started again since the last frame costs no try.
            if self._connection is not None and self._connection.over():
                self.close()
            if self._connection is None:
                self._connection, self._reported = self._connect(), 0
            # After a send that failed, what `ingest` said before it closed is still there,
            # and may be that this frame is to blame. So it is read all the same.
            whole = self._connection.send(frame)
            while not isinstance(heard := self._connection.receive(), Acknowledged):
                if heard is None:
                    return None
                if isinstance(heard, StreamEnded):
                    if heard.code in _BLAMES:
                        raise Blamed(f"ingest ended the stream (code {heard.code}): {heard.text}")
                    return None
            # Each of these is a bug on one side, and no word on the frame.
            if (
                not whole
                or heard.up_to != self._reported + facts
                or heard.series
                or not all(1 <= refusal.place <= facts for refusal in heard.refused)
            ):
                return None
            self._reported = heard.up_to
            acknowledged = True
            return heard.refused
        except OSError, BadFrame:
            # No connection, no answer in time, or bytes that do not follow the page.
            return None
        finally:
            # Whatever the reason: a late acknowledgement would be read as the next frame's.
            if not acknowledged:
                self.close()

    def close(self) -> None:
        """End the stream, if there is one; `settle` would open another."""
        if self._connection is not None:
            connection, self._connection = self._connection, None
            connection.close()
