import logging
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import Protocol

from gregoreo.application.delivery import Delivered, Notifier, Silent
from gregoreo.domain import (
    DomainEvent,
    Labels,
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


type LogEvent = DomainEvent | Delivered


class EventLog(Protocol):
    """Durable, ordered storage of the store's events: append returns once the
    event is durable, with its LSN."""

    def append(self, event: LogEvent) -> int: ...
    def recover(self) -> Iterator[Recorded[LogEvent]]: ...
    def read(self, start: int = 0) -> Iterator[Recorded[LogEvent]]: ...
    def close(self) -> None: ...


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
    `pending`, ordered by LSN, until the notifier accepts it; a `Delivered`
    record in the log says up to which LSN everything went out. On restart the
    log rebuilds every decision, and those past the last `Delivered` are owed
    again. Warming up a new check discards its decisions: they are about the
    past.

    Samples are routed: when a series is defined, the store asks each
    projection that is Selective whether it wants the series, and from then on
    hands that series' samples only to those that do (and to every projection
    that is not Selective). A sample costs the checks that track its series,
    not every check in the store. Definitions reach every projection.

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
    ) -> None:
        """Rebuilds the registry and all projections from the log, then
        delivers whatever was owed when the process stopped."""
        self._log = log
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
        delivered = -1
        for entry in self._log.recover():
            if isinstance(entry.event, Delivered):
                delivered = entry.event.up_to
            else:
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
        Returns the LSN of the sample record.
        """
        # Decide (record), make durable (log), then change state (dispatch):
        # nothing in memory ever reflects an event a crash could take back,
        # and a rejected sample (out of order, labels too long) leaves no
        # trace anywhere. Checks run here, in the write path, instead of a
        # separate evaluator polling the store: that is the point of gregoreo
        # (decisions as soon as data arrives, from exactly that data), and the
        # benchmark is there to say what it costs.
        events = self._registry.record(Labels.of(labels), Sample(timestamp, value))
        lsn = -1
        for event in events:
            lsn = self._log.append(event)
            self._dispatch(Recorded(lsn, event))
        self._pending.extend(sorted(self._drain_checks(), key=_by_lsn))
        self.deliver()
        return lsn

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
        for transition in self._pending:
            try:
                self._notifier.notify(transition)
            except Exception:
                logger.exception(
                    "notifier failed; %d transition(s) stay pending", len(self._pending) - sent
                )
                break
            sent += 1
        if not sent:
            return
        done, self._pending = self._pending[:sent], self._pending[sent:]
        # One sample can make several checks change state, so several
        # transitions share an LSN. The position may only pass an LSN once all
        # of them went out, or a restart would lose the ones that didn't.
        owed = self._pending[0].lsn if self._pending else None
        safe = [t.lsn for t in done if owed is None or t.lsn < owed]
        if safe and safe[-1] > self._delivered:
            self._delivered = safe[-1]
            # Once per round, not per transition: a storm of 500 alerts costs
            # one synced record, not 500.
            self._log.append(Delivered(self._delivered))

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
                case Delivered():
                    continue
                case SampleAppended(series_id, _) if series_id not in wanted:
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
    # getattr, not isinstance(projection, Selective): isinstance against a
    # runtime-checkable Protocol inspects every member on every call, and this
    # runs for each projection on each new series (9,000 at once in a spike).
    selects = getattr(projection, "selects", None)
    return selects is None or selects(labels)


def _by_lsn(transition: Transition) -> int:
    return transition.lsn
