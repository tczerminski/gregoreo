"""A client's stream of reports: each frame becomes one call of the store.

gregoreo/facts/docs/port.md is the authority on what is refused, what ends a stream
and what a client is told, and when.
"""

from collections.abc import Iterator, Sequence

from gregoreo.facts.domain.bundle import Accepted, Bundle, BundleRefusal, Refused
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.port import (
    Acknowledged,
    BadFrame,
    Block,
    EndCode,
    Frame,
    FromClient,
    LabelledSamples,
    LabelledSeries,
    ProblemClosed,
    ProblemOpen,
    Refusal,
    RefusalCode,
    ReportedDelivered,
    ReportedDeliveryFailed,
    Samples,
)
from gregoreo.ingest.application.admission import refusal_code
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.domain.label_rules import (
    DuplicateLabelName,
    NoMetricName,
    normalize_labels,
)

# ID in ACKNOWLEDGED and SERIES in a block are u32; the store's own ids go further.
_MAX_ID = 2**32 - 1

# A report as it goes on: the labels its sample is written with, or why it is refused
# before the store sees it; then the sample's time and value.
type _Refused = tuple[RefusalCode, str]
type _Report = tuple[dict[str, str] | _Refused, int, float]


class Stream:
    """One connection's reports, from its first frame to its end.

    No I/O: it is given frames and returns the frames to send back, so who reads and
    writes the socket is the adapter's. It holds only what the page gives a stream: how
    many reports were settled, the numbers of the scraper replicas it told of, and what
    it told this client of the store's state. All of it ends with the connection.
    """

    def __init__(self, store: TimeSeriesStore) -> None:
        self._store = store
        self._up_to = 0
        # (cluster, replica) -> its REPLICA. The numbers are 1, 2, ... in the dict's own
        # order, so it is read the other way without a second map to keep in step.
        self._replicas: dict[tuple[str, str], int] = {}
        # What this client was told last: the open problems by FACT, and what is owed
        # (None before the first acknowledgement, which always says it).
        self._problems: dict[int, ProblemOpen] = {}
        self._owed: Owed.Summary | None = None

    def take(self, frame: FromClient) -> list[Frame]:
        """Settle the reports of `frame`; returns what changed in the store's state since
        this client was last told, then the frame's one acknowledgement: `Accepted` or
        `Refused` for a `Bundle`, `Acknowledged` for any other.

        BadFrame (code 4) for samples by id that no client using what it was told could
        send. Nothing of the frame is written then, and the stream is over.
        """

        # The phases: the closures (the samples of a frame, by id or by labels; then
        # the two parts of the answer), then settle the frame, and answer.
        def by_id(blocks: Sequence[Block]) -> Iterator[_Report]:
            config = self._store.scrapers
            # By REPLICA; 0 is none.
            replicas: list[tuple[str | None, str | None]] = [(None, None), *self._replicas]

            def named(series_id: int, replica: int) -> dict[str, str] | _Refused:
                """The labels as the replica would have sent them."""
                if replica >= len(replicas):
                    raise BadFrame(
                        EndCode.BAD_BODY, f"replica {replica} was not given in this stream"
                    )
                try:
                    series = self._store.series_labels(series_id)
                except KeyError:
                    raise BadFrame(
                        EndCode.BAD_BODY, f"id {series_id} was never given to a series"
                    ) from None
                if series is None:
                    return RefusalCode.SERIES_DROPPED, f"series {series_id} was dropped"
                labels = dict(series.pairs)
                if config is None:
                    return labels  # and `replica` is 0: without scrapers none gets a number
                # A series written before there were scrapers can hold the replica label.
                # The label means something else now, so its samples would go to
                # another series than the id says.
                if config.replica_label in labels:
                    raise BadFrame(
                        EndCode.BAD_BODY, f"series {series_id} holds the replica label itself"
                    )
                cluster, name = replicas[replica]
                if labels.get(config.cluster_label) != cluster:
                    raise BadFrame(
                        EndCode.BAD_BODY,
                        f"replica {replica} is not of the cluster of series {series_id}",
                    )
                return labels if name is None else {**labels, config.replica_label: name}

            for block in blocks:
                for series_id, value in zip(block.series, block.values, strict=True):
                    yield named(series_id, block.replica), block.time, value

        def by_labels(series: Sequence[LabelledSeries]) -> Iterator[_Report]:
            for one in series:
                labels: dict[str, str] | _Refused
                try:
                    labels = normalize_labels(one.labels)
                except (DuplicateLabelName, NoMetricName) as error:
                    labels = refusal_code(error), str(error)
                for time, value in one.samples:
                    yield labels, time, value

        def told_series(series: Sequence[LabelledSeries]) -> Iterator[tuple[int, int]]:
            """(ID, REPLICA) of each series of the frame, now that it is written."""
            config = self._store.scrapers
            ids = dict(zip(batch, result.series_ids, strict=True))
            place = 1
            for one in series:
                # All samples of `one` have its labels, so the first says it for them.
                series_id = ids.get(place)
                if series_id is None or series_id > _MAX_ID:
                    yield 0, 0
                elif config is None or config.replica_label not in batch[place][0]:
                    yield series_id, 0
                else:
                    # A series has an id here only with both labels or neither: one
                    # alone names no series.
                    sent = batch[place][0]
                    replica = (sent[config.cluster_label], sent[config.replica_label])
                    yield (
                        series_id,
                        self._replicas.setdefault(replica, len(self._replicas) + 1),
                    )
                place += len(one.samples)

        def news() -> list[Frame]:
            """What this client was not told yet of the state, now told."""
            view = self._store.status_view()
            problems = {
                problem.id: ProblemOpen(problem, view.quarantined_alerts.get(problem.subject, 0))
                for problem in view.problems
            }
            # Opened before closed, as the page says: no moment without a problem while
            # one takes the place of another.
            #
            # A cause whose value is NaN, which equals nothing, is still not told again:
            # the store gives the very `QuarantineCause` of the fact each time, and a
            # dataclass equals itself. With a copy, PROBLEM_OPEN would go out before every
            # acknowledgement; an implementation without that identity compares the bits.
            frames: list[Frame] = [
                problem for fact, problem in problems.items() if self._problems.get(fact) != problem
            ]
            frames += [ProblemClosed(fact) for fact in self._problems if fact not in problems]
            if view.owed != self._owed:
                frames.append(view.owed)
            self._problems, self._owed = problems, view.owed
            return frames

        if isinstance(frame, Bundle):
            # Whole or not at all, so its answer has no part taken and part refused, as that of
            # the other frames has. What a report is about is the store's to know.
            #
            # Nothing is caught: the record may be durable when an error comes, and memory
            # behind it. `ingest` ends without an answer, and the client reports the same bundle
            # again on a new stream, which writes nothing twice.
            said = self._store.report_bundle(frame)
            self._up_to += len(frame.reports)
            refusals = tuple(one for one in said if isinstance(one, BundleRefusal))
            lsns = tuple(one for one in said if isinstance(one, int))
            answer = Refused(self._up_to, refusals) if refusals else Accepted(self._up_to, lsns)
            return [*news(), answer]

        batch: dict[int, tuple[dict[str, str], int, float]] = {}  # samples, by place as `refused`
        refused: dict[int, _Refused] = {}
        told: tuple[tuple[int, int], ...] = ()
        places: Sequence[int]  # of the reports the store was given, in its order
        rejected: Sequence[tuple[int, Exception]]
        if isinstance(frame, ReportedDelivered):
            places = range(1, len(frame.deliveries) + 1)
            count, rejected = len(places), self._store.report_delivered(frame.deliveries)
        elif isinstance(frame, ReportedDeliveryFailed):
            places = range(1, len(frame.failures) + 1)
            count, rejected = len(places), self._store.report_delivery_failed(frame.failures)
        else:
            # The whole frame is judged before any of it is written: a BadFrame in the last
            # block must leave the log as it was. A list, not the iterator, for that reason.
            reports = list(
                by_id(frame.blocks) if isinstance(frame, Samples) else by_labels(frame.series)
            )
            for place, (labels, time, value) in enumerate(reports, 1):
                if isinstance(labels, dict):
                    batch[place] = labels, time, value
                else:
                    refused[place] = labels

            # One frame is one batch, with a sync of its own. The page lets `ingest` write
            # several waiting frames under one sync, which is what makes small frames cheap
            # under load. Options were that (the batch then outlives a frame: what each
            # client is told has to be cut out of a shared result) or this. Decided: this
            # reference is the oracle, and a frame alone is the simplest thing to compare
            # with. Cost: a sync per small frame. An implementation made for speed shares.
            #
            # A sample by id takes the same way as one with labels, though its series is
            # known: options were a second way in by id (no lookup by labels, but the rules
            # on order, leaders and checks written twice) or this, one admission for both.
            result = self._store.append_batch(batch.values())
            places, count, rejected = list(batch), len(reports), result.rejected
            if isinstance(frame, LabelledSamples):
                told = tuple(told_series(frame.series))
        # `refusal_code` raises TypeError for an error the page has no code for. The
        # rest of the batch is durable by then and stays so. The error is not caught:
        # `ingest` ends without an acknowledgement, and the client reports the frame
        # again on a new stream, which writes nothing twice. That is right for a bug:
        # any code sent here would make the client drop a report nobody judged. The
        # cost: a client that repeats such a frame ends `ingest` each time, loudly.
        for index, error in rejected:
            refused[places[index]] = refusal_code(error), str(error)

        self._up_to += count
        acknowledged = Acknowledged(
            self._up_to,
            told,
            # The texts are whole here: the codec cuts them to what a frame can carry.
            tuple(Refusal(place, *refused[place]) for place in sorted(refused)),
        )
        # Read after the write, and sent before the acknowledgement: a problem this very
        # frame caused is known to the client by the time the frame is settled for it.
        return [*news(), acknowledged]
