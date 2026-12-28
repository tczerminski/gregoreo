"""The bytes of the port's frames, as gregoreo/facts/docs/port.md lays them out.

A stream is read in three steps: `check_opening` on its first 8 bytes, then for
each frame `head` on 8 bytes, which says how many more there are, and `decode` on
those. `encode` gives a whole frame, padding included. Nothing here reads a socket.

The decoders raise `BadFrame` and nothing else, whatever the bytes, given as many as
the page or the head says: 8 for an opening or a head, then BODY and padding.
`decode` does not check that they are all there: a BODY cut at a block's end, or
short padding, passes. What decodes encodes back to the same bytes, but for a
PROBLEM_OPEN about something this version does not know.

The strings and labels look like the log's (wire.py) and are written again here.
Options were importing those or this. The two formats have a version each: a change
to the log's strings would silently change what clients of the port must send. And
a client that reads a bad frame would be told of a corrupt log (`WALCorrupted`).
Cost: a few lines that say the same thing twice.
"""

import struct
from collections.abc import Callable
from dataclasses import dataclass
from enum import IntEnum
from itertools import pairwise

from gregoreo.facts.domain.bundle import (
    BUNDLE_FACTS,
    MAX_BUNDLE_REPORTS,
    Accepted,
    Bundle,
    BundleRefusal,
    Refused,
)
from gregoreo.facts.domain.checks.check import MAX_NAME_BYTES
from gregoreo.facts.domain.delivery import (
    MAX_RECEIPTS,
    NotificationName,
    Receipt,
    ReportedDelivery,
    ReportedFailure,
)
from gregoreo.facts.domain.events import ErrorValue, QuarantineCause
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    MAX_LENGTH,
    Acknowledged,
    BadFrame,
    Block,
    EndCode,
    Frame,
    FromClient,
    FromIngest,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    Refusal,
    RefusalCode,
    ReportedDelivered,
    ReportedDeliveryFailed,
    Samples,
    StreamEnded,
)
from gregoreo.facts.domain.problems import Problem, ProblemKind

# MAGIC, VERSION and three zeros: all a client says before its first frame.
OPENING = b"GREG\x01\0\0\0"

# How much of the refusals' texts is sent: this many bytes of each, on this many
# refusals of a frame. Without both bounds, a full frame of refused samples would
# have an acknowledgement that does not fit a frame.
MAX_TEXT_BYTES = 256
MAX_TEXTS = 100

# LOG_ID. The log has its own (`event_log.LOG_ID_SIZE`), and this one is not imported from there:
# a change of the log's format must not change a frame, for the reason the strings are here (above).
_LOG_ID_SIZE = 16


class _Kind(IntEnum):
    """KIND."""

    SAMPLES = 1
    DELIVERED = 2
    DELIVERY_FAILED = 3
    LABELLED_SAMPLES = 4
    BUNDLE = 5
    ACKNOWLEDGED = 128
    STREAM_ENDED = 129
    PROBLEM_OPEN = 130
    PROBLEM_CLOSED = 131
    OWED = 132
    ACCEPTED = 133
    REFUSED = 134


_FROM_CLIENT = (
    _Kind.SAMPLES,
    _Kind.DELIVERED,
    _Kind.DELIVERY_FAILED,
    _Kind.LABELLED_SAMPLES,
    _Kind.BUNDLE,
)
_FROM_INGEST = tuple(kind for kind in _Kind if kind not in _FROM_CLIENT)

# ABOUT of PROBLEM_OPEN is a place in this tuple. "unknown" is not in it: it is
# read from any other number, and there is no number to write it as.
_ABOUT: tuple[ProblemKind, ...] = ("check_quarantined", "delivery_failed")


@dataclass(frozen=True, slots=True)
class Head:
    """A frame's first 8 bytes: what follows is `length` bytes of BODY and
    `padding` zeros. `kind` is a plain number, as a client may meet one it does
    not know and has to skip it."""

    kind: int
    length: int

    @property
    def padding(self) -> int:
        return -self.length % 8


def check_opening(first: bytes) -> None:
    """BadFrame (code 1) unless `first`, a stream's first 8 bytes, is the opening."""
    if first != OPENING:
        raise BadFrame(
            EndCode.BAD_OPENING, f"the opening is {first.hex(' ')}, not {OPENING.hex(' ')}"
        )


def head(first: bytes, *, from_ingest: bool = False) -> Head:
    """The head in a frame's first 8 bytes, before the rest is read.

    The order of the checks is the page's, so that every implementation gives one
    code for a frame with two faults. LENGTH comes first: whatever the kind, more
    than the limit is never read. The rest is judged by who reads:

    - `ingest` reads what a client sent. KIND is next, and any kind but a client's
      five is code 2, `ingest`'s own kinds included.
    - A client reads what `ingest` sent (`from_ingest=True`). KIND is not judged:
      a new kind does not change VERSION and a client skips one it does not know,
      for which it needs LENGTH.

    Options were one order for both (a kind of `ingest` sent by a client would then
    get 4 or 2 by the three bytes after it, or a client could not skip) or a flag
    (this).
    """
    length, kind, zeros = struct.unpack("<IB3s", first)
    if length > MAX_LENGTH:
        raise BadFrame(EndCode.TOO_LONG, f"a body of {length} bytes, over {MAX_LENGTH}")
    if not from_ingest and kind not in _FROM_CLIENT:
        raise BadFrame(EndCode.UNKNOWN_KIND, f"kind {kind} is not one a client sends")
    if any(zeros):
        raise BadFrame(EndCode.BAD_BODY, "the three bytes after KIND are not 0")
    return Head(kind, length)


class _Body:
    """A BODY read from its start on, never past its end."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._at = 0

    def left(self) -> int:
        """How many bytes are not read yet."""
        return len(self._data) - self._at

    def take(self, size: int) -> bytes:
        """The next `size` bytes.

        Every read goes through here, so no count from the wire is trusted: the
        size it asks for is only a number, compared with the bytes that are left
        before anything of that size is made. A count of 2**32 - 1 costs no
        memory. Python's integers do not wrap; where they do, count times size
        must be computed in 64 bits, or a huge count comes out small.
        """
        if size > self.left():
            raise BadFrame(
                EndCode.BAD_BODY, f"the body ends {size - self.left()} bytes before a field does"
            )
        start = self._at
        self._at += size
        return self._data[start : self._at]

    def text(self, most: int = 0xFFFF) -> str:
        """A `str` of at most `most` bytes: LENGTH u16, then UTF-8."""
        (length,) = struct.unpack("<H", self.take(2))
        if length > most:
            raise BadFrame(EndCode.BAD_BODY, f"a string of {length} bytes, over {most}")
        try:
            return self.take(length).decode()
        except UnicodeDecodeError:
            raise BadFrame(EndCode.BAD_BODY, "a string is not UTF-8") from None

    def labels(self) -> tuple[tuple[str, str], ...]:
        """`labels`: COUNT u32, then NAME and VALUE each, in the order they stand."""
        (count,) = struct.unpack("<I", self.take(4))
        # One by one, not by the count: a false one fails at the first pair that
        # is not there.
        return tuple((self.text(), self.text()) for _ in range(count))


def decode(head: Head, rest: bytes) -> Frame:
    """The frame of `head`, `rest` being its BODY and padding; BadFrame otherwise."""
    # The padding is cut off first, so no field can be read out of it.
    body = _Body(rest[: head.length])

    def block() -> Block:
        time, count, replica = struct.unpack("<qII", body.take(16))
        if count == 0:
            raise BadFrame(EndCode.BAD_BODY, "a block of no samples")
        # The page puts the samples in columns so that a reader can use them where
        # they lie: VALUES at a multiple of 8, SERIES at one of 4. Here they are
        # copied into tuples. Options were views of the buffer (`memoryview.cast`:
        # no copy, but in the host's byte order, and the buffer must outlive them)
        # or tuples (this): values that compare and are the same on any host.
        # Cost: an object per number, which an implementation made for speed avoids.
        values = struct.unpack(f"<{count}d", body.take(8 * count))
        series = struct.unpack(f"<{count}I", body.take(4 * count))
        if count % 2 and any(body.take(4)):
            raise BadFrame(EndCode.BAD_BODY, "the bytes after an odd block are not 0")
        return Block(time, replica, values, series)

    def labelled_series() -> LabelledSeries:
        labels = body.labels()
        (count,) = struct.unpack("<I", body.take(4))
        if count == 0:
            raise BadFrame(EndCode.BAD_BODY, "a series of no samples")
        return LabelledSeries(
            labels, tuple(struct.unpack("<qd", body.take(16)) for _ in range(count))
        )

    def notification() -> NotificationName:
        about, fact = struct.unpack("<BQ", body.take(9))
        if about > 1:
            raise BadFrame(EndCode.BAD_BODY, f"a notification about {about}")
        check, version = body.text(MAX_NAME_BYTES), body.text(MAX_NAME_BYTES)
        return NotificationName(check, version, None if about else Labels(body.labels()), fact)

    def delivery() -> ReportedDelivery:
        name = notification()
        at, count = struct.unpack("<qI", body.take(12))
        if count > MAX_RECEIPTS:
            raise BadFrame(EndCode.BAD_BODY, f"{count} receipts, over {MAX_RECEIPTS}")
        receipts = (
            Receipt(body.text(), body.text(), body.text(), body.text()) for _ in range(count)
        )
        return ReportedDelivery(name, at, tuple(receipts))

    def failure() -> ReportedFailure:
        name = notification()
        (at,) = struct.unpack("<q", body.take(8))
        return ReportedFailure(name, at, ErrorValue(body.text(), body.text()))

    def reported[Report](report: Callable[[], Report]) -> tuple[Report, ...]:
        """COUNT u32, then that many reports."""
        (count,) = struct.unpack("<I", body.take(4))
        # The bounds of a receipt's fields and of an error's texts, and the order of a
        # group's labels, are the reports' own rules, checked by their types as in
        # `problem_open`.
        try:
            return tuple(report() for _ in range(count))
        except ValueError as refused:
            raise BadFrame(EndCode.BAD_BODY, str(refused)) from None

    def bundle_report() -> Bundle.Report:
        # Each field is judged before the next is read, as the page says: a kind of fact
        # nobody knows is code 2 also where the body ends after it.
        (kind,) = body.take(1)
        if kind not in BUNDLE_FACTS:
            raise BadFrame(EndCode.UNKNOWN_KIND, f"a report of kind {kind} is unknown")
        traits = BUNDLE_FACTS[Bundle.FactKind(kind)]
        (replaces,) = struct.unpack("<Q", body.take(8))
        return Bundle.Report(traits.kind, replaces, body.text(traits.greatest).encode())

    def refusal_code(code: int) -> int:
        return RefusalCode(code) if code in RefusalCode else code

    def refusal_text(index: int) -> str:
        text = body.text()
        # Refused, not cut: `ingest` cuts what it sends, so a longer text is not
        # from a writer that follows the page.
        if len(text.encode()) > (MAX_TEXT_BYTES if index < MAX_TEXTS else 0):
            raise BadFrame(EndCode.BAD_BODY, f"the text of refusal {index + 1} is too long")
        return text

    def refusal(index: int) -> Refusal:
        place, code = struct.unpack("<IH", body.take(6))
        return Refusal(place, refusal_code(code), refusal_text(index))

    def bundle_refusal(index: int) -> BundleRefusal:
        place, code, lsn = struct.unpack("<IHQ", body.take(14))
        return BundleRefusal(place, refusal_code(code), lsn, refusal_text(index))

    def refused[One: (Refusal, BundleRefusal)](
        count: int, one: Callable[[int], One]
    ) -> tuple[One, ...]:
        """That many refusals. A place of no report, or one told twice, leaves a client to guess
        what was refused."""
        refusals: tuple[One, ...] = tuple(one(index) for index in range(count))
        places = (0, *(refusal.place for refusal in refusals))
        if any(place <= last for last, place in pairwise(places)):
            raise BadFrame(EndCode.BAD_BODY, "the places refused do not rise from 1")
        return refusals

    def problem_open() -> ProblemOpen:
        fact, about, at = struct.unpack("<QBq", body.take(17))
        subject, error_type, error_message = body.text(), body.text(), body.text()
        open_alerts, causes = struct.unpack("<IB", body.take(5))
        if causes > 1:
            raise BadFrame(EndCode.BAD_BODY, f"{causes} causes of one problem")
        # The bounds of the error's texts and the order of the labels are the
        # facts' own rules, so the facts' types check them. A `BadFrame` of a cause
        # cut short is a ValueError too, and leaves with the code it came with.
        try:
            error = ErrorValue(error_type, error_message)
            cause = None
            if causes:
                lsn, time, value = struct.unpack("<Qqd", body.take(24))
                cause = QuarantineCause(Labels(body.labels()), time, value, lsn)
        except ValueError as refused:
            raise BadFrame(EndCode.BAD_BODY, str(refused)) from None
        kind: ProblemKind = _ABOUT[about] if about < len(_ABOUT) else "unknown"
        return ProblemOpen(Problem(fact, kind, subject, fact, at, error, cause), open_alerts)

    frame: Frame
    match head.kind:
        case _Kind.SAMPLES:
            blocks = []
            while body.left():
                blocks.append(block())
            frame = Samples(tuple(blocks))
        case _Kind.LABELLED_SAMPLES:
            series = []
            while body.left():
                series.append(labelled_series())
            frame = LabelledSamples(tuple(series))
        case _Kind.DELIVERED:
            frame = ReportedDelivered(reported(delivery))
        case _Kind.DELIVERY_FAILED:
            frame = ReportedDeliveryFailed(reported(failure))
        case _Kind.BUNDLE:
            log_id = body.take(_LOG_ID_SIZE)
            read_up_to, count = struct.unpack("<QI", body.take(12))
            if count > MAX_BUNDLE_REPORTS:
                raise BadFrame(EndCode.BAD_BODY, f"{count} reports, over {MAX_BUNDLE_REPORTS}")
            frame = Bundle(log_id, read_up_to, tuple(bundle_report() for _ in range(count)))
        case _Kind.ACKNOWLEDGED:
            up_to, series_count, refused_count = struct.unpack("<QII", body.take(16))
            ids = tuple(struct.unpack("<II", body.take(8)) for _ in range(series_count))
            frame = Acknowledged(up_to, ids, refused(refused_count, refusal))
        case _Kind.STREAM_ENDED:
            (code,) = struct.unpack("<H", body.take(2))
            frame = StreamEnded(code, body.text())
        case _Kind.PROBLEM_OPEN:
            frame = problem_open()
        case _Kind.PROBLEM_CLOSED:
            frame = ProblemClosed(*struct.unpack("<Q", body.take(8)))
        case _Kind.OWED:
            frame = Owed.Summary(*struct.unpack("<QQ", body.take(16)))
        case _Kind.ACCEPTED:
            up_to, count, zeros = struct.unpack("<QI4s", body.take(16))
            if any(zeros):
                raise BadFrame(EndCode.BAD_BODY, "the four bytes after COUNT are not 0")
            frame = Accepted(up_to, struct.unpack(f"<{count}Q", body.take(8 * count)))
        case _Kind.REFUSED:
            up_to, count = struct.unpack("<QI", body.take(12))
            if count == 0:
                raise BadFrame(EndCode.BAD_BODY, "a REFUSED that refuses nothing")
            frame = Refused(up_to, refused(count, bundle_refusal))
        case _:
            raise BadFrame(EndCode.UNKNOWN_KIND, f"kind {head.kind} is unknown")
    if body.left():
        raise BadFrame(EndCode.BAD_BODY, f"{body.left()} bytes after the last field")
    # Refused, not ignored, here and in the other bytes that must be 0. Ignored, a
    # client that miscounts or leaves its buffer's old bytes there would go
    # unnoticed until it met a stricter reader. Refused, each frame has one
    # spelling. Cost: a pass over at most 7 bytes.
    if any(rest[head.length :]):
        raise BadFrame(EndCode.BAD_BODY, "the padding is not 0")
    return frame


def decode_reported(head: Head, rest: bytes) -> FromClient:
    """`decode` for `ingest`, which takes only what a client reports; BadFrame (code 2)
    for any other kind, whatever its body. `head` refuses those before the rest is read;
    here the type says so too."""
    # The `isinstance` is for the type checker, to which `decode` returns any frame. It is
    # never false once the kind is a client's.
    if head.kind in _FROM_CLIENT and isinstance(
        frame := decode(head, rest),
        FromClient,
    ):
        return frame
    raise BadFrame(EndCode.UNKNOWN_KIND, f"kind {head.kind} is not one a client sends")


def decode_told(head: Head, rest: bytes) -> FromIngest | None:
    """`decode` for a client, which reads what `ingest` tells; None for a kind it has to
    skip, whatever its body: one this version does not know, or a client's own."""
    # The `isinstance` is for the type checker, as in `decode_reported`.
    if head.kind in _FROM_INGEST and not isinstance(
        frame := decode(head, rest),
        FromClient,
    ):
        return frame
    return None


def encode(frame: Frame) -> bytes:
    """The whole frame: its head, BODY and padding.

    ValueError or struct.error for a frame the page does not allow (an empty block,
    columns of two lengths, a number out of its field, a string over 65,535 bytes,
    a check's name or version over 255, more than 16 receipts, a BODY over the limit,
    a problem of kind "unknown", a bundle of more than 4,096 reports, a REFUSED that refuses
    nothing). That is a bug of the caller, and sending the bytes would end a stream that
    other reports share.

    Not checked: how the fields agree with each other or with the stream (that the places
    of refusals rise, which `decode` asks; a REPLICA with ID 0). That is the caller's.
    """

    def text(value: str, most: int = 0xFFFF) -> bytes:
        raw = value.encode()
        if len(raw) > most:
            raise ValueError(f"a string of {len(raw)} bytes, over {most}")
        return struct.pack("<H", len(raw)) + raw

    def labels(pairs: tuple[tuple[str, str], ...]) -> bytes:
        return struct.pack("<I", len(pairs)) + b"".join(text(x) for pair in pairs for x in pair)

    def block(of: Block) -> bytes:
        n = len(of.values)
        if n == 0:
            raise ValueError("a block of no samples")
        # The head is 16 bytes and VALUES 8 each, so only SERIES can end off a
        # multiple of 8: after an odd count, by 4 bytes. `struct` counts what it is
        # given, so columns of two lengths are refused by it.
        return struct.pack(
            f"<qII{n}d{n}I{4 * (n % 2)}x", of.time, n, of.replica, *of.values, *of.series
        )

    def labelled_series(of: LabelledSeries) -> bytes:
        if not of.samples:
            raise ValueError("a series of no samples")
        samples = (struct.pack("<qd", time, value) for time, value in of.samples)
        count = struct.pack("<I", len(of.samples))
        return b"".join((labels(of.labels), count, *samples))

    def notification(of: NotificationName) -> bytes:
        return b"".join(
            (
                struct.pack("<BQ", of.group is None, of.lsn),
                text(of.check, MAX_NAME_BYTES),
                text(of.version, MAX_NAME_BYTES),
                b"" if of.group is None else labels(of.group.pairs),
            )
        )

    def delivery(of: ReportedDelivery) -> bytes:
        if len(of.receipts) > MAX_RECEIPTS:
            raise ValueError(f"{len(of.receipts)} receipts, over {MAX_RECEIPTS}")
        fields = (
            text(field)
            for told in of.receipts
            for field in (told.recipient, told.channel, told.target, told.reference)
        )
        counted = struct.pack("<qI", of.at, len(of.receipts))
        return b"".join((notification(of.name), counted, *fields))

    def failure(of: ReportedFailure) -> bytes:
        at = struct.pack("<q", of.at)
        return b"".join((notification(of.name), at, text(of.error.type), text(of.error.message)))

    def bundle_report(of: Bundle.Report) -> bytes:
        content = text(of.content.decode(), BUNDLE_FACTS[of.kind].greatest)
        return struct.pack("<BQ", of.kind, of.replaces) + content

    def refusal_text(index: int, whole: str) -> bytes:
        # The bounds on the texts are kept here and not by whoever refuses: an
        # acknowledgement then fits a frame whatever the caller gives. The cut may
        # fall inside a character, whose first bytes "ignore" drops; nothing else
        # can be invalid in text that was just encoded.
        room = MAX_TEXT_BYTES if index < MAX_TEXTS else 0
        return text(whole.encode()[:room].decode(errors="ignore"))

    def refusal(index: int, of: Refusal) -> bytes:
        return struct.pack("<IH", of.place, of.code) + refusal_text(index, of.text)

    def bundle_refusal(index: int, of: BundleRefusal) -> bytes:
        return struct.pack("<IHQ", of.place, of.code, of.lsn) + refusal_text(index, of.text)

    def problem_open(problem: Problem, open_alerts: int) -> bytes:
        # `index` raises ValueError for "unknown": the number it was read from is
        # lost, and `ingest`, the only one to send this frame, knows its problems.
        about = _ABOUT.index(problem.kind)
        cause = problem.cause
        return b"".join(
            (
                struct.pack("<QBq", problem.id, about, problem.since_at),
                text(problem.subject),
                text(problem.error.type),
                text(problem.error.message),
                struct.pack("<IB", open_alerts, cause is not None),
                b""
                if cause is None
                else struct.pack("<Qqd", cause.lsn, cause.timestamp, cause.value)
                + labels(cause.labels.pairs),
            )
        )

    def kind_and_body() -> tuple[_Kind, bytes]:
        match frame:
            case Samples(blocks):
                return _Kind.SAMPLES, b"".join(map(block, blocks))
            case LabelledSamples(series):
                return _Kind.LABELLED_SAMPLES, b"".join(map(labelled_series, series))
            case ReportedDelivered(deliveries):
                count = struct.pack("<I", len(deliveries))
                return _Kind.DELIVERED, count + b"".join(map(delivery, deliveries))
            case ReportedDeliveryFailed(failures):
                count = struct.pack("<I", len(failures))
                return _Kind.DELIVERY_FAILED, count + b"".join(map(failure, failures))
            case Bundle(log_id, read_up_to, reports):
                if len(log_id) != _LOG_ID_SIZE:
                    raise ValueError(f"a log id of {len(log_id)} bytes")
                if len(reports) > MAX_BUNDLE_REPORTS:
                    raise ValueError(f"{len(reports)} reports, over {MAX_BUNDLE_REPORTS}")
                counted = struct.pack("<QI", read_up_to, len(reports))
                return _Kind.BUNDLE, b"".join((log_id, counted, *map(bundle_report, reports)))
            case Acknowledged(up_to, ids, refused):
                counts = struct.pack("<QII", up_to, len(ids), len(refused))
                pairs = (struct.pack("<II", series_id, replica) for series_id, replica in ids)
                refusals = (refusal(i, r) for i, r in enumerate(refused))
                return _Kind.ACKNOWLEDGED, b"".join((counts, *pairs, *refusals))
            case StreamEnded(code, reason):
                return _Kind.STREAM_ENDED, struct.pack("<H", code) + text(reason)
            case ProblemOpen(problem, open_alerts):
                return _Kind.PROBLEM_OPEN, problem_open(problem, open_alerts)
            case ProblemClosed(fact):
                return _Kind.PROBLEM_CLOSED, struct.pack("<Q", fact)
            case Accepted(up_to, lsns):
                return _Kind.ACCEPTED, struct.pack(f"<QI4x{len(lsns)}Q", up_to, len(lsns), *lsns)
            case Refused(up_to, told):
                if not told:
                    raise ValueError("a REFUSED that refuses nothing")
                counted = struct.pack("<QI", up_to, len(told))
                refusals = (bundle_refusal(i, r) for i, r in enumerate(told))
                return _Kind.REFUSED, b"".join((counted, *refusals))
            case _:  # OWED, the one frame left: another would have no such fields
                return _Kind.OWED, struct.pack("<QQ", frame.count, frame.oldest)

    kind, body = kind_and_body()
    if len(body) > MAX_LENGTH:
        raise ValueError(f"a body of {len(body)} bytes, over {MAX_LENGTH}")
    return struct.pack("<IB3x", len(body), kind) + body + bytes(-len(body) % 8)
