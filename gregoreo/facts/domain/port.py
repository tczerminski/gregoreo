"""The frames of the port into `ingest`, as values.

What each one means, and every rule about it, is in gregoreo/facts/docs/port.md;
their bytes are `gregoreo/facts/infrastructure/port_codec.py`'s. The names are the
page's, but for the reports of deliveries: `Delivered` and `DeliveryFailed` are the facts
that `ingest` writes, so what a client sends is `ReportedDelivered` and
`ReportedDeliveryFailed`. BUNDLE and its two answers are in bundle.py, beside the kinds
of fact that its reports become.

The values hold what was sent and judge nothing: whether a series has a metric
name or a sample is too old is `ingest`'s to say, report by report, with a refusal.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from enum import IntEnum

from gregoreo.facts.domain.bundle import Accepted, Bundle, Refused
from gregoreo.facts.domain.delivery import ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.problems import Problem

# The most bytes a BODY may have. It bounds the buffer of a connection, and how
# long one client's frame keeps `ingest` from the others. Here, not in the codec: a
# client's domain cuts its reports into frames by it.
MAX_LENGTH = 262_144


class EndCode(IntEnum):
    """Why `ingest` ends a stream: CODE of STREAM_ENDED."""

    BAD_OPENING = 1
    UNKNOWN_KIND = 2
    TOO_LONG = 3
    BAD_BODY = 4


# The ends that are about the frame in hand. Any other code, known or not, is about none.
BLAMING_CODES = (EndCode.UNKNOWN_KIND, EndCode.TOO_LONG, EndCode.BAD_BODY)


class RefusalCode(IntEnum):
    """Why `ingest` refuses a report: CODE of a refusal in ACKNOWLEDGED or REFUSED."""

    NO_METRIC_NAME = 1
    DUPLICATE_LABEL_NAME = 2
    LABEL_TOO_LONG = 3
    TOO_MANY_LABELS = 4
    MISSING_CLUSTER_LABEL = 5
    MISSING_REPLICA_LABEL = 6
    OUT_OF_ORDER = 7
    SAMPLE_CONFLICT = 8
    TOO_OLD = 9
    TOO_FAR_IN_FUTURE = 10
    TIME_OUT_OF_RANGE = 11
    TOO_LARGE = 12
    NOT_OWED = 13
    SERIES_DROPPED = 14
    ANOTHER_IN_FORCE = 15
    INVALID_CONTENT = 16
    ENTITY_TWICE = 17
    NO_ROOM = 18
    ENDED_SINCE_READ = 19
    ANOTHER_LOG = 20


class BadFrame(ValueError):
    """Bytes that do not follow the page. The stream ends with `code`.

    Not a refusal: a refusal is about one report and the stream goes on. After a
    frame that cannot be read, nothing says where the next one starts.

    In the domain, not beside the codec: not every rule of a frame is about its
    bytes alone. An id `ingest` never gave is a bad frame too, and only the
    stream, which knows the ids, can say so.
    """

    def __init__(self, code: EndCode, text: str) -> None:
        super().__init__(text)
        self.code = code


@dataclass(frozen=True, slots=True)
class Block:
    """Samples of one time, from one scraper replica (0 for none), in columns:
    `values[i]` is a sample of the series whose id is `series[i]`."""

    time: int
    replica: int
    values: Sequence[float]
    series: Sequence[int]


@dataclass(frozen=True, slots=True)
class Samples:
    """SAMPLES: samples of series whose ids the client knows."""

    blocks: tuple[Block, ...]


@dataclass(frozen=True, slots=True)
class LabelledSeries:
    """One series of LABELLED_SAMPLES: its labels and its samples, (time, value) each.

    The labels are pairs and not `Labels`, which are sorted and unique: they are
    here as the sender gave them, repeated names and empty values included, since
    `ingest` refuses some of those and must see them to do it.
    """

    labels: tuple[tuple[str, str], ...]
    samples: tuple[tuple[int, float], ...]


@dataclass(frozen=True, slots=True)
class LabelledSamples:
    """LABELLED_SAMPLES: samples of series whose ids the client does not know."""

    series: tuple[LabelledSeries, ...]


@dataclass(frozen=True, slots=True)
class ReportedDelivered:
    """DELIVERED: notifications that went out."""

    deliveries: tuple[ReportedDelivery, ...]


@dataclass(frozen=True, slots=True)
class ReportedDeliveryFailed:
    """DELIVERY_FAILED: notifications that could not be sent."""

    failures: tuple[ReportedFailure, ...]


@dataclass(frozen=True, slots=True)
class Refusal:
    """A report `ingest` will not accept as sent; `place` is its place in the frame, from 1.

    `code` is a `RefusalCode`, or a plain number when this version has no name
    for it: a new code does not change the protocol's version, and a client must
    still learn that the report was refused.
    """

    place: int
    code: int
    text: str


@dataclass(frozen=True, slots=True)
class Acknowledged:
    """ACKNOWLEDGED: every report up to number `up_to` is settled.

    `series` are the series of a LABELLED_SAMPLES frame in its order, (id,
    replica) each. `refused` are the refusals among the reports of this frame.
    """

    up_to: int
    series: tuple[tuple[int, int], ...]
    refused: tuple[Refusal, ...]


@dataclass(frozen=True, slots=True)
class StreamEnded:
    """STREAM_ENDED: `ingest`'s last word on a connection. `code` is a number, not
    an `EndCode`, because a client must take one it has no name for."""

    code: int
    text: str


@dataclass(frozen=True, slots=True)
class ProblemOpen:
    """PROBLEM_OPEN: a problem of `ingest`, and the alerts a quarantine holds open."""

    problem: Problem
    open_alerts: int


@dataclass(frozen=True, slots=True)
class ProblemClosed:
    """PROBLEM_CLOSED: the problem that `fact` opened is over."""

    fact: int


# What a client may report. A plain assignment, not `type` as below: the readers ask it with
# `isinstance`, which takes a union and not a `type` alias.
FromClient = Samples | LabelledSamples | ReportedDelivered | ReportedDeliveryFailed | Bundle

# What `ingest` may say. A client's own frames are none of it.
# OWED carries an `Owed.Summary`, and has no class of its own here: the count and the
# oldest fact are the machine's to say, and a frame called `Owed` would be a second thing
# of that name.
type FromIngest = (
    Acknowledged | Accepted | Refused | StreamEnded | ProblemOpen | ProblemClosed | Owed.Summary
)

type Frame = FromClient | FromIngest
