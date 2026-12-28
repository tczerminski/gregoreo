"""The gateway's one stream to `ingest`: requests settled on it, and what `ingest` says of
its own state.

The rules are gregoreo/facts/docs/port.md's: "ACKNOWLEDGED", "The state of `ingest`",
"When the stream ends", "The gateway". Why the gateway is as it is: docs/adr/0080.
"""

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.owed_watch import OwedWatch
from gregoreo.facts.domain.port import (
    BLAMING_CODES,
    Acknowledged,
    BadFrame,
    LabelledSamples,
    ProblemClosed,
    ProblemOpen,
    RefusalCode,
    Samples,
    StreamEnded,
)
from gregoreo.gateway.application.ports import Connect, Connection
from gregoreo.gateway.domain.packing import LabelPairs, ReportedSample, pack

# The most entries the table of ids holds. One more clears it, and every series then goes
# with its labels once more.
#
# Options were no limit (a sender whose labels never repeat fills the memory), dropping
# the entry used longest ago (each sample by id then has to note its use) or this. Cost:
# with more live series than this the table never settles, and most requests carry
# labels. ADR 0080 has the bytes per entry.
MAX_KNOWN = 1_000_000


@dataclass(frozen=True, slots=True)
class Accepted:
    """Every sample of the request is settled, and none was refused."""


@dataclass(frozen=True, slots=True)
class SomeRefused:
    """Every sample is settled. The refused ones are (index in the request, why) each, and
    will be refused again however often they are sent."""

    reasons: tuple[tuple[int, str], ...]


@dataclass(frozen=True, slots=True)
class Unsettled:
    """Some samples may not be written: the sender has to send the whole request again.
    Those that are written already are written once all the same."""

    reason: str


@dataclass(frozen=True, slots=True)
class Blamed:
    """A frame of this request made `ingest` end the stream, and would again, so the
    request must not be sent again. The frames after it were not sent."""

    text: str


type Outcome = Accepted | SomeRefused | Unsettled | Blamed


@dataclass(frozen=True, slots=True)
class Known:
    """The state of `ingest` as of now: its open problems, the notifications it owes, for
    how many seconds the oldest has been the same (None with nothing owed), and whether that
    is too long. The last two are the `OwedWatch`'s word."""

    problems: tuple[ProblemOpen, ...]
    owed: Owed.Summary
    waited: float | None
    overdue: bool


@dataclass(frozen=True, slots=True)
class Unknown:
    """`ingest` did not say how it is, for this reason."""

    reason: str


type StateOfIngest = Known | Unknown


class IngestStream:
    """Settles requests on one stream to `ingest`, which it opens when it needs one.

    One frame is in flight: it is sent, and its acknowledgement read, before the next. The
    page allows more. Options were a window of frames (no round trip per frame, but a
    client then has to read while it sends, or both sides wait on full sockets, and to
    find the frame that an end blames) or one (this). Cost: a round trip per frame, so
    `ingest` cannot write two frames of a request under one sync.

    `settle` and `state` wait, as long as the connection's deadline allows for each frame.
    An exception that leaves them before a frame's acknowledgement closes the stream: the
    acknowledgement would otherwise be read as the next frame's.
    """

    class Stream:
        """One connection and all that holds only as long as it does: the ids, the count
        of reports, the state told. Kept together so that a new stream cannot start with
        something of the last one: `ingest` may have restarted meanwhile with another
        scrapers' config, under which an old id is another series.

        There is no enum of states: there is a stream or there is none, and no call
        returns between a frame and its acknowledgement with the stream left open.
        """

        def __init__(
            self,
            connection: Connection,
            max_known: int,
            watch: OwedWatch,
            clock: Callable[[], float],
        ) -> None:
            self.connection = connection
            # Labels as sent -> (id, replica). The key is the pairs in the sender's order,
            # so two spellings of a series are two entries. Options were normalized labels
            # (one entry, but the label rules are `ingest`'s, and would be here again), the
            # request's own bytes (no decoding of a known series, but a table for each
            # format; right for a gateway made for speed) or this.
            self.ids: dict[LabelPairs, tuple[int, int]] = {}
            # As of the last acknowledgement; there is none before the first.
            self.state: Known
            self._problems: dict[int, ProblemOpen] = {}  # by the fact that opened each
            self._owed: Owed.Summary | None = None  # None until it is told
            self._max_known = max_known
            self._watch = watch  # the `IngestStream`'s, which outlives this stream
            self._clock = clock
            self._reported = 0  # the number of the last report settled

        def report(self, frame: Samples | LabelledSamples) -> Acknowledged | Unsettled | Blamed:
            """Send `frame` and read to its acknowledgement, taking in the state told
            before it and the ids told with it. After any other answer the stream is over.
            """
            if isinstance(frame, Samples):
                reports, series = sum(len(block.values) for block in frame.blocks), 0
            else:
                reports, series = sum(len(one.samples) for one in frame.series), len(frame.series)
            # After a send that failed, what `ingest` said before it closed is still there,
            # and may be the one word that keeps this frame from being sent for ever: that
            # it is to blame. So it is read all the same.
            whole = self.connection.send(frame)
            while not isinstance(heard := self.connection.receive(), Acknowledged):
                match heard:
                    case None:
                        return Unsettled("the stream to ingest ended")
                    case StreamEnded(code, text):
                        told = f"ingest ended the stream (code {code}): {text}"
                        return Blamed(told) if code in BLAMING_CODES else Unsettled(told)
                    case ProblemOpen():
                        self._problems[heard.problem.id] = heard
                    case ProblemClosed(fact):
                        self._problems.pop(fact, None)
                    case Owed.Summary():
                        self._owed = heard
                    case _:  # ACCEPTED or REFUSED, no answer to samples: a bug on one side
                        return Unsettled("ingest answered a bundle that it was not sent")
            # Each of these is a bug on one side. A frame that did not go out whole cannot
            # be settled, and "none owed" would be made up here if OWED was never told.
            if (
                not whole
                or self._owed is None
                or heard.up_to != self._reported + reports
                or len(heard.series) != series
                or not all(1 <= refusal.place <= reports for refusal in heard.refused)
            ):
                return Unsettled("ingest acknowledged a frame it was not sent, or told no state")
            self._reported = heard.up_to
            # Every acknowledgement is a word on what is owed, one of samples as much as one
            # of a question, as each is current. Options were questions alone, but a
            # monitor that asks once an hour would then start the wait with its question.
            now = self._clock()
            self._watch.told(self._owed, now)
            self.state = Known(
                tuple(self._problems.values()),
                self._owed,
                waited=self._watch.waited(now),
                overdue=self._watch.state is OwedWatch.State.OVERDUE,
            )
            if isinstance(frame, LabelledSamples):
                for one, (series_id, replica) in zip(frame.series, heard.series, strict=True):
                    # The latest id told holds, and 0 is none: an older one goes.
                    self.ids.pop(one.labels, None)
                    if series_id:
                        if len(self.ids) >= self._max_known:
                            self.ids.clear()
                        self.ids[one.labels] = series_id, replica
            return heard

        def forget(self, dropped: set[LabelPairs]) -> None:
            """Forget the ids of these labels, under every spelling and replica that shares
            one. It reads the whole table, but only when retention dropped a series in use.
            """
            gone = {self.ids[labels][0] for labels in dropped if labels in self.ids}
            self.ids = {labels: told for labels, told in self.ids.items() if told[0] not in gone}

    def __init__(
        self,
        connect: Connect,
        # Monotonic: a wall clock can be set, and nothing would then have waited an hour.
        clock: Callable[[], float] = time.monotonic,
        *,
        max_known: int = MAX_KNOWN,
    ) -> None:
        self._connect = connect
        self._clock = clock
        self._max_known = max_known
        # Here and not in `Stream`: a restart of `ingest` delivers nothing, so the wait goes
        # on over it. Unlike an id, what is owed means the same on the next stream.
        self._watch = OwedWatch()
        self._stream: IngestStream.Stream | None = None

    def settle(self, samples: Sequence[ReportedSample]) -> Outcome:
        """Report the samples of one request, in the sender's order; what became of it.

        Nothing is repeated here. The sender has the whole request and repeats it, so the
        gateway needs no queue, and a sample is never held in two places.
        """
        stream = self._live()
        # With no stream there are no ids either, and the first frame opens one. So a
        # request of which no frame can carry anything is answered without `ingest`.
        packed = pack(samples, stream.ids if stream else {})
        reasons = list(packed.refused)  # a copy: `ingest`'s refusals are added to it
        dropped: set[LabelPairs] = set()
        for frame, indices in packed.frames:
            answer = self._report(frame)
            if isinstance(answer, Unsettled | Blamed):
                # Also when some samples are known to be refused: a sender told only of
                # those would drop the others. The rest of the request is not sent.
                return answer
            stream, acknowledged = answer
            for refusal in acknowledged.refused:
                index = indices[refusal.place - 1]
                if refusal.code == RefusalCode.SERIES_DROPPED:
                    dropped.add(samples[index][0])
                # `ingest` sends no text from the 101st refusal of a frame on.
                code = refusal.code
                name = code.name if isinstance(code, RefusalCode) else f"refused with code {code}"
                reasons.append((index, refusal.text or name))
        if stream and dropped:
            # After the last frame, not at the first refusal: every dropped series of the
            # request is then found in one round, and the sender repeats once.
            stream.forget(dropped)
            # No number: one series can be here under two spellings.
            return Unsettled("ingest dropped series that this request reports by their ids")
        return SomeRefused(tuple(reasons)) if reasons else Accepted()

    def state(self) -> StateOfIngest:
        """How `ingest` is now, asked with a frame of no reports: it tells every change
        before it acknowledges one. Options were what the last request brought (free, but
        as old as that request), a timer (a second thing to do for the one thread) or
        this. Cost: a round trip per question."""
        self._live()
        answer = self._report(Samples(()))
        if isinstance(answer, Unsettled):
            return Unknown(answer.reason)
        if isinstance(answer, Blamed):
            return Unknown(answer.text)
        stream, _ = answer
        return stream.state

    def close(self) -> None:
        """End the stream, if there is one; `settle` and `state` would open another."""
        if self._stream is not None:
            stream, self._stream = self._stream, None
            stream.connection.close()

    def _live(self) -> Stream | None:
        """The stream, unless there is none or it was found over, and is then closed.

        Asked before a request and never inside one. An `ingest` that restarted between two
        requests then costs nobody a 503. Inside a request the ids of the frames to come are
        chosen already, and a new stream would not know them.
        """
        if self._stream is not None and self._stream.connection.over():
            self.close()
        return self._stream

    def _report(
        self, frame: Samples | LabelledSamples
    ) -> tuple[Stream, Acknowledged] | Unsettled | Blamed:
        """`Stream.report` on the one stream, opened if there is none; closed unless the
        frame was acknowledged, whatever the reason, an exception included."""
        acknowledged = False
        try:
            if self._stream is None:
                self._stream = self.Stream(
                    self._connect(), self._max_known, self._watch, self._clock
                )
            answer = self._stream.report(frame)
            if isinstance(answer, Unsettled | Blamed):
                return answer
            acknowledged = True
            return self._stream, answer
        except (OSError, BadFrame) as error:
            # No connection, no answer in time, or bytes that do not follow the page.
            return Unsettled(f"no acknowledgement from ingest: {error}")
        finally:
            if not acknowledged:
                self.close()
