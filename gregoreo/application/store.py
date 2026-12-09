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
        self._check_ids = {id(c) for c in self._checks}
        self._touched: dict[int, Check] = {}
        names = [c.name for c in self._checks]
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"duplicate check names: {', '.join(duplicates)}")
        self._notifier = notifier if notifier is not None else Silent()
        self._quarantined: list[Quarantine] = []
        self._salvaged: list[Transition] = []  # from quarantined checks, not yet drained
        # Series -> the projections its samples go to, in projection order.
        self._routes: dict[SeriesId, tuple[Projection, ...]] = {}

        # No Delivered record yet means nothing has gone out: everything is owed.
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
        owed = self._pending[0].lsn if self._pending else None
        safe = [t.lsn for t in done if owed is None or t.lsn < owed]
        if safe and safe[-1] > self._delivered:
            self._delivered = safe[-1]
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
        wanted: dict[SeriesId, None] = {}  # routed during warm-up too, as on replay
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
        name = getattr(projection, "name", type(projection).__name__)
        logger.error("projection %s quarantined at LSN %d", name, lsn, exc_info=error)
        # By identity: two projections may well compare equal.
        self._projections = [p for p in self._projections if p is not projection]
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
    selects = getattr(projection, "selects", None)  # Selective, without a slow isinstance
    return selects is None or selects(labels)


def _by_lsn(transition: Transition) -> int:
    return transition.lsn
