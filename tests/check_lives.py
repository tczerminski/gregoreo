"""A shard whose checks are defined, defined otherwise and removed, written in either of two ways:

- BY_INGEST: by a real store that is started again for each change, with the checks it is to
  have.
- BY_HAND: the real log and audit writers and their encoders, and a model of the alerts that is
  no code of gregoreo's.

By hand, a definition announces what the values there were make it say, as the releases before
did, unless `announces` is False. Then both write the same facts, decisions and audit
(tests/test_check_lives.py holds it), so the model is the oracle of `ingest`; and a page must
say the same of both, where no definition had anything to announce. What a test expects is in
thresholds, values and minutes; the LSNs and the identities come from the log itself
(`Shard.written`, `Shard.identity`), never from a page.

The model: a check fires for a host while the host's last value is above the threshold. No
debounce, one series a host.
"""

from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any, Literal

import pytest

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    ErrorValue,
    Labels,
    QuarantineCause,
    Receipt,
    RetentionForced,
    Sample,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesId,
)
from gregoreo.facts.domain.audit import Audited, CheckDefinedEntry, DecidingSample
from gregoreo.facts.domain.checks import Check, canonical
from gregoreo.facts.domain.checks.base import Alert, AlertTransition, Cause, CheckClosing
from gregoreo.facts.domain.checks.decisions import AlertChanged, SeriesPhaseChanged
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.checks.phases import SeriesPhase, Window
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure import compacted
from gregoreo.facts.infrastructure.audit_codec import write_records
from gregoreo.facts.infrastructure.audit_log import AUDIT
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from gregoreo.query.application.live_shard import LiveShard
from tests.board_tools import Node, tree
from tests.definitions_in_force import InForce
from tests.explain_store import WALL, Receipts
from tests.readers import answer_of, page_of
from tests.stores import append_reported, audit_writes, disk_events, open_disk_store, read_segment

type Form = Literal["by ingest", "by hand"]

FORMS: tuple[Form, ...] = ("by ingest", "by hand")
forms = pytest.mark.parametrize("form", FORMS)
# A story of an alert that a definition opens, or that goes on under another version: only an
# audit of the releases before has one, and it is written by hand.
announced = pytest.mark.parametrize("form", ["by hand"])

MINUTE = 60_000
OK, FIRING = Alert.State.OK, Alert.State.FIRING


def check_of(name: str, threshold: float) -> Check:
    return Check(name, {"__name__": "temp"}, threshold, independent_by=["host"])


class Shard:
    """The shard in `data`. Each sample is a minute of data time after the one before, from
    minute 1; each change of the checks a minute of wall time after the one before, from
    WALL + 1 min."""

    def __init__(self, data: Path, form: Form) -> None:
        self.data = data
        self.form = form
        self.thresholds: dict[str, float] = {}
        self.minute = 0
        self.now = WALL
        # Whether BY_HAND writes that the receiver was told; BY_INGEST always does.
        self.delivers = True
        self.announces = True
        self._values: dict[str, float] = {}
        # The minute of each host's last sample.
        self._last: dict[str, int] = {}
        # What the hand of BY_HAND knows of what it wrote.
        self._definitions = InForce()
        self._firing: dict[str, set[str]] = {}
        self._ids: dict[str, SeriesId] = {}
        self._newest: dict[SeriesId, tuple[Sample, int]] = {}

    # What happens to the shard.

    def define(self, name: str, threshold: float) -> str:
        """The check `name` with this threshold from here on; its identity."""
        check = check_of(name, threshold)
        assert self.identity(name) != check.identity
        before = self.identity(name)
        self.thresholds[name] = threshold
        if not self._restarted():
            self._define_alone(check, before)
        return check.identity

    def remove(self, name: str) -> None:
        check = check_of(name, self.thresholds.pop(name))
        if not self._restarted():
            self._remove_alone(check)

    def remove_old(self, name: str, threshold: float) -> None:
        """A removal that names a version before the one that runs. By hand only."""
        assert self.form == "by hand"
        self.now += MINUTE
        old = check_of(name, threshold)
        [cited] = [lsn for identity, lsn, _ in self.written(name) if identity == old.identity]
        with self._log() as log:
            fact = CheckRemoved(old.name, old.version, self.now)
            written = append_reported(log, fact, cited)
            log.audit([Audited(written.lsn, written.event, context=written.context)])

    def samples(self, *values: float, host: str = "a") -> None:
        if self.form == "by ingest":
            with self._store() as store:
                for value in values:
                    self.minute += 1
                    store.append(_series(host), self.minute * MINUTE, value)
                    self._values[host] = value
            return
        with self._log() as log:
            for value in values:
                self.minute += 1
                self._sample_alone(log, host, value)
                self._values[host] = value

    def batch(self, *values: float) -> None:
        """`samples` of host a, all in one record of the log. By `ingest` only."""
        assert self.form == "by ingest"
        first, self.minute = self.minute + 1, self.minute + len(values)
        with self._store() as store:
            store.append_batch(
                [(_series("a"), (first + i) * MINUTE, value) for i, value in enumerate(values)]
            )
        self._values["a"] = values[-1]

    def quarantine(self, name: str, on: str | None = None) -> None:
        """The check raised on its definition's own record, so on no sample, or on the last
        sample of host `on`. By hand only."""
        assert self.form == "by hand"
        self.now += MINUTE
        error = ErrorValue("ZeroDivisionError", "float division by zero")
        identity = check_of(name, self.thresholds[name]).identity
        with self._log() as log:
            failed, cause = self._definitions.held[name].lsn, None
            if on is not None:
                sample, failed = self._newest[self._id(on)]
                labels = Labels.of(_series(on))
                cause = QuarantineCause(labels, sample.timestamp, sample.value, failed)
            fact = CheckQuarantined(identity, failed, cause, error, self.now)
            log.audit([Audited(at.lsn, at.event) for at in log.append(fact)])

    def roll(self) -> None:
        """The segment ends. A check that is defined later sees the samples of the last two, by hand."""
        if self.form == "by ingest":
            with self._store(segment_size=1) as store:
                store.roll_and_retain()
            return
        with self._log(segment_size=1) as log:
            oldest = log.segments()[0].start

            def _snapshot(lsn: int) -> Snapshot:
                """What a store writes of its series: the newest time of each, and its newest
                sample while a segment holds it. A reader learns from it what is before the
                segment. Not here are the parts that only a start of `ingest` reads (the checks'
                states, the open alerts, the problems)."""
                return replace(
                    self._definitions.snapshot(lsn),
                    last_timestamps={
                        i: sample.timestamp for i, (sample, _) in self._newest.items()
                    },
                    newest_samples={
                        i: held for i, held in self._newest.items() if held[1] >= oldest
                    },
                )

            assert log.roll(_snapshot)

    def compact(self) -> None:
        """The oldest segment that is no `.col` yet becomes one."""
        with self._log() as log:
            start = log.compactable()
            assert start is not None
            end = next(segment.end for segment in log.segments() if segment.start == start)
            with DiskMedium(self.data, base_of, read_only=True) as medium:
                built = compacted.build(log.log_id, start, read_segment(medium, start))
            log.begin_compaction(start)
            log.write_compaction(built.records)
            self._audited(log, SegmentCompacted(start, end, *log.seal_compaction()))
            log.retire_segment(start)

    def forget(self) -> None:
        """Retention deletes the oldest segment."""
        with self._log() as log:
            oldest = log.segments()[0]
            self._audited(log, RetentionForced(oldest.start, oldest.end, "ttl", 0))
            log.delete_segment(oldest.start)

    # What it wrote.

    def identity(self, name: str) -> str | None:
        found = self.thresholds.get(name)
        return None if found is None else check_of(name, found).identity

    def written(self, name: str = "hot") -> list[tuple[str, int, int]]:
        """(identity, LSN, wall time) of each definition of `name` in the log."""
        events = ((entry.lsn, entry.event) for entry in disk_events(self.data))
        return [
            (event.identity, lsn, event.at)
            for lsn, event in events
            if isinstance(event, CheckDefined) and event.identity.rpartition("@")[0] == name
        ]

    def _checks(self) -> list[Check]:
        """Made again for each use: a check keeps the state of its series."""
        return [check_of(name, threshold) for name, threshold in self.thresholds.items()]

    # A start of the store for each change.

    def _store(self, segment_size: int = 1 << 20) -> Any:
        return open_disk_store(
            self.data,
            self._checks(),
            Receipts(),
            lambda: self.now,
            segment_size=segment_size,
        )

    def _restarted(self) -> bool:
        """Whether a start wrote the change (BY_INGEST)."""
        self.now += MINUTE
        if self.form == "by hand":
            return False
        with self._store():
            pass
        return True

    # By hand.

    @contextmanager
    def _log(self, segment_size: int = 1 << 20) -> Iterator[LogWriter]:
        self.data.mkdir(exist_ok=True)
        with DiskMedium(self.data, base_of) as medium:
            log = LogWriter(medium, segment_size=segment_size)
            try:
                list(log.recover()[1])
                log.finish_recovery()
                yield log
            finally:
                log.close()

    def _audited[E: (RetentionForced, SegmentCompacted)](self, log: LogWriter, event: E) -> None:
        log.audit([Audited(at.lsn, at.event) for at in log.append(event)])

    def _define_alone(self, check: Check, before: str | None) -> None:
        firing = (
            {host for host, value in self._values.items() if value > self.thresholds[check.name]}
            if self.announces
            else set()
        )
        with self._log() as log:
            replaced = self._definitions.held.get(check.name)
            cited = () if replaced is None else (replaced.lsn,)
            at = append_reported(log, CheckDefined.of(canonical(check), self.now), *cited)
            entries = [Audited(at.lsn, at.event, context=at.context)]
            told = []
            if before is not None:
                closing = CheckClosing(check.name, before.rpartition("@")[2], at.lsn)
                entries.append(Audited(at.lsn, closing, at=self.now))
                told.append(self._told(NotificationName(*_split(before), None, at.lsn), OK))
            for host in sorted(firing):
                announced = AlertTransition(
                    check.name,
                    check.version,
                    _group(host),
                    OK,
                    FIRING,
                    at.lsn,
                    self._last[host] * MINUTE,
                    self._id(host),
                    Labels.of(_series(host)),
                    None,
                    Cause.CHECK_DEFINED,
                )
                entries.append(Audited(at.lsn, announced))
                name = NotificationName(check.name, check.version, _group(host), at.lsn)
                told.append(self._told(name, FIRING))
            log.audit(entries)
            self._report(log, told)
        self._definitions.met(at)
        self._firing[check.name] = firing

    def _remove_alone(self, check: Check) -> None:
        with self._log() as log:
            fact = CheckRemoved(check.name, check.version, self.now)
            at = append_reported(log, fact, self._definitions.held[check.name].lsn)
            self._definitions.met(at)
            log.audit([Audited(at.lsn, at.event)])
            name = NotificationName(check.name, check.version, None, at.lsn)
            self._report(log, [self._told(name, OK)])
        self._firing[check.name] = set()

    def _sample_alone(self, log: LogWriter, host: str, value: float) -> None:
        labels, at = Labels.of(_series(host)), self.minute * MINUTE
        events: list[Any] = []
        if host not in self._last:
            events.append(SeriesDefined(self._id(host), labels))
        events.append(SampleAppended(self._id(host), Sample(at, value)))
        moved = []
        # The order the log has for the decisions of one sample: by identity.
        for check in sorted(self._checks(), key=lambda check: check.identity):
            firing = self._firing[check.name]
            if (value > self.thresholds[check.name]) is (host in firing):
                continue
            (firing.discard if host in firing else firing.add)(host)
            to = FIRING if host in firing else OK
            was = OK if to is FIRING else FIRING
            identity = (check.name, check.version)
            phases = (SeriesPhase(was.value), SeriesPhase(to.value))
            events.append(SeriesPhaseChanged(*identity, self._id(host), *phases, Window(at, 1)))
            events.append(AlertChanged(*identity, _group(host), self._id(host), was, to))
            moved.append((identity, to))
        self._last[host] = self.minute
        [(_, lsns)] = log.append_encoded([log.encode(events)])
        sampled = next(
            lsn
            for lsn, event in zip(lsns, events, strict=True)
            if isinstance(event, SampleAppended)
        )
        self._newest[self._id(host)] = (Sample(at, value), sampled)
        log.audit(
            [
                Audited(sampled, event, sample=DecidingSample(labels, value), timestamp=at)
                for event in events
                if isinstance(event, SeriesPhaseChanged | AlertChanged)
            ]
        )
        names = [(NotificationName(*of, _group(host), sampled), to) for of, to in moved]
        self._report(log, [self._told(name, to) for name, to in names])

    def _id(self, host: str) -> SeriesId:
        return self._ids.setdefault(host, SeriesId(len(self._ids) + 1))

    def _told(self, name: NotificationName, state: Alert.State) -> Delivery:
        """As `Receipts` tells it."""
        receipt = Receipt("alice", "slack", "#ops", f"ref-{name.lsn}")
        return Delivery(name, state, self.now, (receipt,))

    def _report(self, log: LogWriter, told: Sequence[Delivery]) -> None:
        if told and self.delivers:
            log.audit([Audited(e.lsn, e.event) for e in log.append(Delivered(tuple(told)))])


def unrecorded(data: Path, identity: str) -> None:
    """The audit loses one entry, the definition of `identity`. The rest is as it was written,
    and the log still has the fact."""
    writes = list(audit_writes(data).values())
    with DiskMedium(data) as medium, closing(medium.open(AUDIT)) as audit:
        _, kind, header = next(iter(audit.recover()))
    with DiskMedium(data) as medium:
        medium.delete(AUDIT)
    with DiskMedium(data) as medium, closing(medium.open(AUDIT)) as audit:
        assert list(audit.recover()) == []
        audit.append(kind, header)
        for write in writes:
            kept = [
                entry
                for entry in write
                if not isinstance(entry, CheckDefinedEntry) or entry.defined.identity != identity
            ]
            for payload in write_records(kept) if kept else ():
                audit.append(RecordType.AUDIT, payload)


def rows_of(section: Node) -> list[str]:
    """The words of each fact of a list of a page, with no time."""
    return [
        " ".join(part.text() for part in row.having("class", "p"))
        for row in section.tagged("li")
        if "fact" in row.classes()
    ]


def why_opened(live: LiveShard) -> dict[tuple[str, str], str]:
    """Why each open alert was opened, by its check and its host: what its row on the status
    page says, once its own page said the same. Under a definition that opened one, the page
    also says what that changed."""
    said = {}
    alerts = answer_of(live, "/api/shard")["open_alerts"]
    rows = tree(page_of(live, "/")).by_id("open-alerts").having("data-sent")
    for alert, row in zip(alerts, rows, strict=True):
        where = f"/alerts/{alert['check']}/{alert['group_key']}/{alert['opened']['lsn']}"
        assert where in [link.attrs["href"] for link in row.tagged("a")]
        [value] = row.having("class", "value")
        [card] = tree(page_of(live, where)).having("data-card", "why")
        why = card.having("class", "v")[0].text()
        assert why == value.text(), f"{where}: its page says {why}, its row {value.text()}"
        said[alert["check"], alert["group"]["host"]] = value.text()
    return said


def _split(identity: str) -> tuple[str, str]:
    name, _, version = identity.rpartition("@")
    return name, version


def _series(host: str) -> dict[str, str]:
    return {"__name__": "temp", "host": host}


def _group(host: str) -> Labels:
    return Labels.of({"host": host})
