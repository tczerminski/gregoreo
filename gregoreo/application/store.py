import logging
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from gregoreo.application.delivery import Notifier, Silent
from gregoreo.domain import (
    Delivered,
    Delivery,
    DomainEvent,
    Labels,
    OutOfOrderSample,
    Projection,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
    SeriesRegistry,
)
from gregoreo.domain.checks import Check, Transition

logger = logging.getLogger(__name__)


def _wall_ms() -> int:
    return time.time_ns() // 1_000_000


class EventLog(Protocol):
    """Durable, ordered storage of the store's events.

    Domain events are written in batches: `encode` turns one sample's events
    into whatever the log stores, or raises ValueError if they can't be
    stored; `append_encoded` writes a batch of those and yields, as each part
    becomes durable, the LSN of every event. `append` writes one delivery
    round and returns it as recorded: one Delivered, or several if the round
    doesn't fit one record (all but the last then carry no position, -1).
    """

    def encode(self, events: Sequence[DomainEvent]) -> Any: ...
    def append_encoded(self, batch: Sequence[Any]) -> Iterator[tuple[int, list[int]]]: ...
    def append(self, event: Delivered) -> list[Recorded[Delivered]]: ...
    def roll_if_needed(self) -> bool:
        """Start a new segment if the log has them and the active one is full.

        Called after every batch and every delivery round, never inside one
        (docs/adr/0025); True if it rolled."""
        ...

    def recover(self) -> Iterator[Recorded[DomainEvent]]: ...
    def read(self, start: int = 0) -> Iterator[Recorded[DomainEvent]]: ...
    def close(self) -> None: ...


@dataclass(frozen=True)
class BatchResult:
    """What became of each sample of a batch, by its index in the batch.

    `lsns[i]` is the LSN of sample i, or None if it was rejected; `rejected`
    lists (i, error) for those, in batch order. A rejected sample left no
    trace: nothing of it was written or applied.
    """

    lsns: tuple[int | None, ...]
    rejected: tuple[tuple[int, Exception], ...]


@dataclass(frozen=True)
class Quarantine:
    """A projection taken out of dispatch because `apply` raised at `lsn`."""

    projection: Projection
    lsn: int
    error: Exception


class TimeSeriesStore:
    """The write path: the log is the single source of truth, everything else is derived.

    Projections (check state, for instance) are fed each event right after it
    is durable, so they react to data as it arrives instead of polling for it,
    and they never see anything a crash could take back.

    Checks' decisions are delivered at least once. Every transition waits in
    `pending`, ordered by LSN, until the notifier accepts it. Each delivery
    round is a `Delivered` event in the log: which transitions went out, to
    whom, how and where, and up to which LSN everything did. Projections see
    it like any other event. On restart the log rebuilds every decision, and
    those past the delivered position are owed again. Warming up a new check
    discards its decisions: they are about the past.

    Samples are routed: when a series is defined, the store asks each
    Observer whether it observes the series, and from then on hands that
    series' samples only to those that do (and to every projection that is
    not an Observer). Routes are the observers of each series. A sample
    costs the checks that track its series, not every check in the store.
    Definitions reach every projection.

    A projection whose `apply` raises is quarantined: taken out of dispatch
    and its state no longer trusted. Decisions it made from earlier records
    are still delivered; whatever the failing record produced is dropped. Replay
    hits the same record, so the projection is quarantined at the same LSN
    again and the store always starts. The registry is not a projection: an
    error there means the log itself is inconsistent, and stays fatal.
    """

    def __init__(
        self,
        log: EventLog,
        projections: Iterable[Projection] = (),
        notifier: Notifier | None = None,
        clock: Callable[[], int] = _wall_ms,
    ) -> None:
        """Rebuilds the registry and all projections from the log, then
        delivers whatever was owed when the process stopped.

        `clock` gives wall time in ms. It is used only to stamp when a
        notification went out; checks decide in data time."""
        self._log = log
        self._clock = clock
        self._registry = SeriesRegistry()
        self._projections = list(projections)
        self._checks = [p for p in self._projections if isinstance(p, Check)]
        # Checks that got an event since the last drain, in projection order:
        # only they can have new transitions. By id, since checks may compare
        # equal; a quarantined check leaves both.
        #
        # Why: after routing, draining every check after every append was 72%
        # of push's cost with 1,000 checks (a sample reached 13 of them, the
        # drain all 1,000). Options were a "has transitions" flag on the Check
        # protocol, which every check type would have to keep right, or the
        # store tracking whom it dispatched to, which it knows anyway. The
        # second keeps the protocol as it is, for the price of a set lookup
        # per dispatched event.
        self._check_ids = {id(c) for c in self._checks}
        self._touched: dict[int, Check] = {}
        names = [c.name for c in self._checks]
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"duplicate check names: {', '.join(duplicates)}")
        self._notifier = notifier if notifier is not None else Silent()
        self._quarantined: list[Quarantine] = []
        self._salvaged: list[Transition] = []  # from quarantined checks, not yet drained
        # Series -> the projections its samples go to, in projection order.
        #
        # docs/adr/0011. Why route at all: handing every sample to every check and letting
        # each discard what it doesn't track costs ~0.16 µs per check per
        # sample, so a sample paid for every check in the store; with 1,000
        # selective checks push cost more than polling every second. Options:
        #   - match each sample against an index of check matchers: per-sample
        #     work, and a second index to keep;
        #   - decide once per series, when it is defined (this): a series'
        #     labels never change, and a series gets many samples but one
        #     definition, so the matching cost moves where it is rare.
        # Trade-offs: a new series costs O(projections) to route, memory is a
        # tuple per series, and a projection's selection can't change while
        # it is live (a new matcher means a new check, warmed up from the log).
        # Tuples, not lists: routes are read per sample and rebuilt only on
        # subscribe or quarantine, both rare.
        self._routes: dict[SeriesId, tuple[Projection, ...]] = {}

        # No Delivered record yet means nothing has gone out: everything is owed.
        # There are no logs from before delivery existed, so no "first start
        # on an old log" case to tell apart (we had one, with a marker record,
        # and dropped it as complexity for data that doesn't exist).
        # The highest position, not the last: part of a round too big for one
        # record carries none (-1), and a position never moves back anyway.
        delivered = -1
        for entry in self._log.recover():
            if isinstance(entry.event, Delivered):
                delivered = max(delivered, entry.event.up_to)
            self._dispatch(entry)
        # Every check, in check order, so replay drains like the live path.
        self._touched = {id(c): c for c in self._checks}
        replayed = sorted(self._drain_checks(), key=_by_lsn)

        self._delivered = delivered
        self._pending = [t for t in replayed if t.lsn > delivered]
        self.deliver()

    def append(self, labels: Mapping[str, str], timestamp: int, value: float) -> int:
        """
        Append a sample, defining the series first if it is new.
        Returns the LSN of the sample; raises if the sample is rejected.

        A batch of one: one record and one sync per call. Use append_batch to
        pay one sync for many samples.
        """
        result = self.append_batch([(labels, timestamp, value)])
        if result.rejected:
            raise result.rejected[0][1]
        lsn = result.lsns[0]
        assert lsn is not None
        return lsn

    def append_batch(self, samples: Iterable[tuple[Mapping[str, str], int, float]]) -> BatchResult:
        """Append many samples with one write and one sync (group commit).

        Every sample is validated first; a sample out of order (also against
        an earlier one of the same series in this batch) or one the log can't
        encode is rejected and reported, and the rest are written. Checks see
        the samples once they are durable, in batch order, and transitions
        are delivered once for the whole batch.
        """
        # Decide (record), make durable (log), then change state (dispatch):
        # nothing in memory ever reflects an event a crash could take back,
        # and a rejected sample leaves no trace anywhere. Checks run here, in
        # the write path, instead of a separate evaluator polling the store:
        # that is the point of gregoreo (decisions as soon as data arrives,
        # from exactly that data), and the benchmark is there to say what it
        # costs.
        #
        # docs/adr/0013. The batch is explicit, chosen by the caller (a
        # scrape, a remote-write request), rather than formed in the
        # background from concurrent appends within a time window: no threads,
        # the same input always makes the same records, and "returned" still
        # means "durable". The price: checks see a sample only once its whole
        # batch is durable, so push latency grows by the time to write the
        # rest of the batch. Bad samples are rejected one by one rather than
        # failing the batch, as Prometheus does, so one stale sample doesn't
        # lose a scrape.
        batch = self._registry.batch()
        accepted: list[tuple[int, list[DomainEvent]]] = []
        encoded: list[Any] = []
        rejected: list[tuple[int, Exception]] = []
        count = 0
        for index, (labels, timestamp, value) in enumerate(samples):
            count += 1
            try:
                events = batch.record(Labels.of(labels), Sample(timestamp, value))
            except (OutOfOrderSample, ValueError) as error:
                rejected.append((index, error))
                continue
            try:
                encoded.append(self._log.encode(events))
            except ValueError as error:
                batch.undo()  # its definition must not be used by later samples
                rejected.append((index, error))
                continue
            accepted.append((index, events))
        lsns: list[int | None] = [None] * count
        if accepted:
            for position, event_lsns in self._log.append_encoded(encoded):
                index, events = accepted[position]
                for event, lsn in zip(events, event_lsns, strict=True):
                    self._dispatch(Recorded(lsn, event))
                lsns[index] = event_lsns[-1]
            self._pending.extend(sorted(self._drain_checks(), key=_by_lsn))
            self._log.roll_if_needed()
            self.deliver()
        return BatchResult(tuple(lsns), tuple(rejected))

    def deliver(self) -> None:
        """Notify pending transitions in LSN order, stopping at the first failure.

        A failure is logged, not raised: the sample is already durable, and
        whatever wasn't delivered stays pending for the next try. A Delivered
        record is appended once per round, and only passes an LSN when every
        transition with that LSN went out; a crash before it is durable means
        re-delivery, which at-least-once allows.
        """
        # docs/adr/0006. Why at least once and not exactly once: exactly once would need the
        # notifier's side effect and our record of it to commit together,
        # which a webhook or a pager can't do. So delivery may repeat, never
        # skip, and consumers deduplicate by (check, series, lsn).
        #
        # Why stop at the first failure instead of skipping ahead: delivery
        # is in LSN order, and a single position can only describe a prefix.
        # Skipping would need a set of delivered transitions in the log.
        sent = 0
        deliveries: list[Delivery] = []
        for transition in self._pending:
            try:
                receipts = self._notifier.notify(transition)
            except Exception:
                logger.exception(
                    "notifier failed; %d transition(s) stay pending", len(self._pending) - sent
                )
                break
            at = self._clock()
            deliveries += [Delivery.of(transition, receipt, at) for receipt in receipts]
            sent += 1
        if not sent:
            return
        done, self._pending = self._pending[:sent], self._pending[sent:]
        # One sample can make several checks change state, so several
        # transitions share an LSN. The position may only pass an LSN once all
        # of them went out, or a restart would lose the ones that didn't.
        owed = self._pending[0].lsn if self._pending else None
        safe = [t.lsn for t in done if owed is None or t.lsn < owed]
        moved = bool(safe) and safe[-1] > self._delivered
        if moved:
            self._delivered = safe[-1]
        # Recorded even when the position can't move (a transition at the
        # same LSN failed): those notifications did go out, and the log is
        # where the facts live. A restart still notifies again from the
        # position, so they may be recorded twice; at least once allows it.
        if not (moved or deliveries):
            return
        # Once per round, not per transition: a storm of 500 alerts costs
        # one synced record (or a few, if it doesn't fit one), not 500.
        for entry in self._log.append(Delivered(self._delivered, tuple(deliveries))):
            self._dispatch(entry)
        self._log.roll_if_needed()

    def latest(self, matcher: Mapping[str, str]) -> list[tuple[SeriesId, Labels, Sample]]:
        """Read-only: the newest sample of every series whose labels include `matcher`.

        Not part of the write path; it exists so a polling evaluator can be
        compared against checks evaluated on write.
        """
        return self._registry.latest(matcher)

    @property
    def pending(self) -> tuple[Transition, ...]:
        """Transitions not yet accepted by the notifier, in LSN order."""
        return tuple(self._pending)

    @property
    def quarantined(self) -> tuple[Quarantine, ...]:
        return tuple(self._quarantined)

    def subscribe(self, projection: Projection) -> None:
        """Attach a new projection: warm it up from history, then keep it live."""
        if isinstance(projection, Check) and projection.name in self._check_names():
            raise ValueError(f"duplicate check name: {projection.name}")
        # Routed during warm-up too, as on replay: the same samples reach the
        # projection either way, so warm-up costs what replay would.
        wanted: dict[SeriesId, None] = {}
        for entry in self._log.read():
            match entry.event:
                case SampleAppended(series_id, _) if series_id not in wanted:
                    continue
                case Delivered(_, deliveries) if _is_observer(projection) and not any(
                    d.series_id in wanted for d in deliveries
                ):
                    continue
            try:
                projection.apply(entry)
                match entry.event:
                    case SeriesDefined(series_id, labels) if _wants(projection, labels):
                        wanted[series_id] = None
            except Exception as error:
                self._quarantine(projection, entry.lsn, error)
                return
        self._projections.append(projection)
        for series_id in wanted:
            self._routes[series_id] = (*self._routes[series_id], projection)
        if isinstance(projection, Check):
            projection.drain()  # decisions about the past: discard
            self._checks.append(projection)
            self._check_ids.add(id(projection))

    def _dispatch(self, entry: Recorded[DomainEvent]) -> None:
        self._registry.apply(entry.event)  # fatal on error: see the class docstring
        match entry.event:
            case SampleAppended(series_id, _):
                for projection in self._routes[series_id]:
                    try:
                        projection.apply(entry)
                        self._touch(projection)
                    except Exception as error:
                        self._quarantine(projection, entry.lsn, error)
            case SeriesDefined(series_id, labels):
                route = []
                for projection in tuple(self._projections):
                    try:
                        projection.apply(entry)
                        self._touch(projection)
                        if _wants(projection, labels):
                            route.append(projection)
                    except Exception as error:
                        self._quarantine(projection, entry.lsn, error)
                # A projection that raised was quarantined before it could join.
                self._routes[series_id] = tuple(route)
            # No case for "none of these": the three are every kind of
            # DomainEvent, and the registry, which ran first, refuses others.
            # So the match never falls through, which coverage counts as a
            # branch never taken.
            case Delivered(_, deliveries):  # pragma: no branch
                # Routed like the samples it is about: to the projections that
                # observe one of its series, and to every one that isn't an
                # Observer. Sending it to all would undo routing: every check
                # touched, so drained, after every round (docs/adr/0011).
                wanted = {id(p) for d in deliveries for p in self._routes.get(d.series_id, ())}
                for projection in tuple(self._projections):
                    if id(projection) not in wanted and _is_observer(projection):
                        continue
                    try:
                        projection.apply(entry)
                        self._touch(projection)
                    except Exception as error:
                        self._quarantine(projection, entry.lsn, error)

    def _touch(self, projection: Projection) -> None:
        if id(projection) in self._check_ids:
            self._touched[id(projection)] = projection  # type: ignore[assignment]

    def _quarantine(self, projection: Projection, lsn: int, error: Exception) -> None:
        # docs/adr/0007. Why quarantine, and not the alternatives:
        #   - fail the append: the record is already durable, so the caller
        #     would see an error for data that was in fact stored, and one
        #     buggy check would stop ingestion for everyone;
        #   - fail the store (stop the shard): the same bug is hit again on
        #     replay, so the store could never start again;
        #   - skip the record and carry on: the check's state may be half
        #     updated, and its later decisions would come from a state nobody
        #     can explain.
        # Quarantine keeps the data flowing and the other checks honest, and
        # is deterministic for deterministic bugs: replay quarantines at the
        # same LSN. The cost: an environmental error (out of memory) may not
        # repeat on replay, so live and restarted states can differ, and a
        # quarantined check stays out until it is replaced.
        name = getattr(projection, "name", type(projection).__name__)
        logger.error("projection %s quarantined at LSN %d", name, lsn, exc_info=error)
        # By identity: two projections may well compare equal.
        self._projections = [p for p in self._projections if p is not projection]
        # O(series) per quarantine, accepted: it happens once per broken
        # check, and keeping a reverse index for it would cost on every route.
        for series_id, route in self._routes.items():
            if any(p is projection for p in route):
                self._routes[series_id] = tuple(p for p in route if p is not projection)
        if any(c is projection for c in self._checks):
            self._checks = [c for c in self._checks if c is not projection]
            self._check_ids.discard(id(projection))
            self._touched.pop(id(projection), None)
            # Decisions from records before the failing one came from a sound
            # state and keep their place in delivery; whatever the failing
            # record produced is dropped with the half-updated state.
            try:
                self._salvaged += [t for t in projection.drain() if t.lsn < lsn]
            except Exception:
                logger.exception("could not drain quarantined check %s", name)
        self._quarantined.append(Quarantine(projection, lsn, error))

    def _check_names(self) -> set[str]:
        """Names of active and quarantined checks: a quarantined check's
        transitions may still be on their way, so its name stays taken."""
        quarantined = (q.projection for q in self._quarantined)
        return {c.name for c in (*self._checks, *quarantined) if isinstance(c, Check)}

    def _drain_checks(self) -> list[Transition]:
        salvaged, self._salvaged = self._salvaged, []
        touched, self._touched = self._touched, {}
        return salvaged + [t for check in touched.values() for t in check.drain()]

    def close(self) -> None:
        self._log.close()

    def __enter__(self) -> "TimeSeriesStore":
        return self

    def __exit__(self, *exc) -> None:
        self.close()


def _wants(projection: Projection, labels: Labels) -> bool:
    """Whether samples of a series with these labels go to the projection."""
    # getattr, not isinstance(projection, Observer): isinstance against a
    # runtime-checkable Protocol inspects every member on every call, and this
    # runs for each projection on each new series (9,000 at once in a spike).
    observes = getattr(projection, "observes", None)
    return observes is None or observes(labels)


def _is_observer(projection: Projection) -> bool:
    return getattr(projection, "observes", None) is not None


def _by_lsn(transition: Transition) -> int:
    return transition.lsn
