"""A shard as the releases before wrote it: a definition announced the alerts it found open.

Those stores fed a check the samples from before its definition, and wrote into the audit, at
the definition's LSN, an alert for each group that was over the threshold then. `ingest` writes
none any more. `query` still reads such an audit, so what it says of one is tested on this
writer's: the real log and audit writers and their encoders, the check language's own `Check`
for what is decided, and nothing of `ingest`'s store.

`open_announcing_store` opens a shard as `open_disk_store` does, for one writer after another
of one directory: samples one by one, and an operator's drops.
"""

import copy
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any

from gregoreo.facts.domain import (
    CheckDefined,
    CheckRemoved,
    Delivered,
    Delivery,
    DeliveryFailed,
    DropReason,
    ErrorValue,
    Labels,
    Receipt,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import Audited, DecidingSample
from gregoreo.facts.domain.checks import Alert, AlertTransition, Check, CheckClosing, canonical
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.definitions_in_force import InForce
from tests.stores import append_reported


@contextmanager
def open_announcing_store(
    data: Path,
    checks: Iterable[Check] = (),
    receiver: Any = None,
    clock: Callable[[], int] = lambda: 0,
) -> Iterator[AnnouncingStore]:
    data.mkdir(exist_ok=True)
    with (
        DiskMedium(data, base_of) as medium,
        closing(LogWriter(medium, segment_size=1 << 20)) as log,
    ):
        yield AnnouncingStore(log, checks, receiver, clock)


class AnnouncingStore:
    def __init__(
        self, log: LogWriter, checks: Iterable[Check], receiver: Any, clock: Callable[[], int]
    ) -> None:
        self._log, self._receiver, self._clock = log, receiver, clock
        self._labels: dict[SeriesId, Labels] = {}
        self._newest: dict[SeriesId, int] = {}
        self._defined = 0  # the highest id there was: none is used again
        self._failing = False
        in_force = InForce()
        self._checks = sorted(checks, key=lambda check: check.identity)
        for entry in log.recover()[1]:
            in_force.met(entry)
            self._met(entry)
        log.finish_recovery()
        for check in self._checks:  # the samples there were: decided, and told to nobody
            check.drain(), check.decided()
        wanted = {check.name for check in self._checks}
        for name, entry in in_force.said().items():
            if name not in wanted:
                removed = CheckRemoved(name, entry.event.version, clock())
                at = append_reported(log, removed, entry.lsn)
                log.audit([Audited(at.lsn, at.event, context=at.context)])
                self._tell([CheckClosing(name, entry.event.version, at.lsn)])
        ended = {check.name: in_force.held.get(check.name) for check in self._checks}
        self._define(
            [
                (check, ended[check.name])
                for check in self._checks
                if (was := ended[check.name]) is None or was.event.identity != check.identity
            ]
        )

    def append(self, labels: Mapping[str, str], timestamp: int, value: float) -> int:
        series, sample = Labels.of(labels), Sample(timestamp, value)
        known = [series_id for series_id, held in self._labels.items() if held == series]
        events: list[Any] = []
        if not known:
            known = [SeriesId(self._defined + 1)]
            events.append(SeriesDefined(known[0], series))
        events.append(SampleAppended(known[0], sample))
        # What it decides stands in its record, so before there is an LSN.
        decided = []
        for check in copy.deepcopy(self._checks):
            for event in events:
                check.apply(Recorded(0, event))
            decided += check.decided()
        [(_, lsns)] = self._log.append_encoded([self._log.encode([*events, *decided])])
        lsn = lsns[len(events) - 1]
        for at, event in zip(lsns, events, strict=False):
            self._met(Recorded(at, event))
        by = DecidingSample(series, value)
        self._log.audit([Audited(lsn, one, sample=by, timestamp=timestamp) for one in decided])
        self._tell([told for check in self._checks for told in check.drain()])
        for check in self._checks:
            check.decided()
        return lsn

    def drop_series(self, matcher: Mapping[str, str], note: str) -> None:
        wanted = matcher.items()
        ids = [i for i, labels in self._labels.items() if wanted <= dict(labels.pairs).items()]
        labels = tuple(self._labels[series_id] for series_id in ids)
        drop = SeriesDropped(tuple(ids), DropReason.OPERATOR, note, self._clock())
        [at] = self._log.append(drop)
        self._met(at)
        closed = [told for check in self._checks for told in check.drain()]
        for check in self._checks:
            check.decided()
        self._log.audit(
            [Audited(at.lsn, drop, labels), *(Audited(at.lsn, one, drop=drop) for one in closed)]
        )
        self._tell(closed)

    def _met(self, entry: Recorded[Any]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels):
                self._labels[series_id], self._defined = labels, series_id
            case SampleAppended(series_id, sample):
                self._newest[series_id] = sample.timestamp
            case SeriesDropped(series_ids):
                for series_id in series_ids:
                    del self._labels[series_id]
            case _:
                return
        for check in self._checks:
            check.apply(entry)

    def _define(self, new: list[tuple[Check, Recorded[CheckDefined] | None]]) -> None:
        """Those that come, in one record, each with the version it replaces."""
        if not new:
            return
        now = self._clock()
        facts = [
            (CheckDefined.of(canonical(check), now), () if old is None else (old.lsn,))
            for check, old in new
        ]
        entries: list[Any] = []
        told: list[Any] = []
        for at, (check, old) in zip(self._log.append_bundle(facts, now), new, strict=True):
            said: list[Any] = []
            if old is not None:
                said.append(CheckClosing(check.name, old.event.version, at.lsn))
            said += [self._announced(check, alert, at.lsn) for alert in check.alerts()]
            entries.append(Audited(at.lsn, at.event, context=at.context))
            entries += [
                Audited(at.lsn, one, at=now if isinstance(one, CheckClosing) else None)
                for one in said
                if one is not None
            ]
            told += [one for one in said if one is not None]
        self._log.audit(entries)
        self._tell(told)

    def _announced(self, check: Check, alert: Alert, lsn: int) -> AlertTransition | None:
        if alert.state is not Alert.State.FIRING:
            return None
        return AlertTransition(
            check.name,
            check.version,
            alert.group,
            Alert.State.OK,
            Alert.State.FIRING,
            lsn,
            self._newest[alert.series_id],
            alert.series_id,
            alert.labels,
            None,
            Cause.CHECK_DEFINED,
        )

    def _tell(self, decided: Iterable[Any]) -> None:
        """Hand each on, until the receiver fails: from then on nobody is told."""
        taken = []
        for one in decided if self._receiver is not None and not self._failing else ():
            group = None if isinstance(one, CheckClosing) else one.group
            try:
                receipts = tuple(self._receiver.notify(one))
            except Exception as error:  # noqa: BLE001 (whatever a receiver raises)
                self._failing = True
                fact = DeliveryFailed(
                    one.check, one.version, group, one.lsn, ErrorValue.of(error), self._clock()
                )
                failed = self._log.append(fact)
                self._log.audit([Audited(at.lsn, at.event) for at in failed])
                break
            taken.append(self._delivery(one, receipts))
        self._delivered(taken)

    def deliver(self, one: Any, receipts: tuple[Receipt, ...]) -> None:
        """One decision alone was told of, whatever else is owed."""
        self._delivered([self._delivery(one, receipts)])

    def _delivery(self, one: Any, receipts: tuple[Receipt, ...]) -> Delivery:
        state = Alert.State.OK if isinstance(one, CheckClosing) else one.to_state
        return Delivery(NotificationName.of(one), state, self._clock(), receipts)

    def _delivered(self, taken: list[Delivery]) -> None:
        if taken:
            written = self._log.append(Delivered(tuple(taken)))
            self._log.audit([Audited(at.lsn, at.event) for at in written])
