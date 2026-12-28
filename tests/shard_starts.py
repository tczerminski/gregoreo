"""A shard on disk that starts again and again, and is told what it runs through a bundle.

The store under test is built as it is in production: no check is handed in. What a test sees
of a check's life it sees through `check_of`, the documented seam that builds one: `Lives`
makes checks that note what they are fed.
"""

import json
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any, override

from gregoreo.facts.domain import DomainEvent, Labels, Recorded, SampleAppended, SeriesDefined
from gregoreo.facts.domain.audit import AuditEntry
from gregoreo.facts.domain.checks import Check, CheckClosing, canonical
from gregoreo.facts.domain.checks.definition import check_of
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.disk_medium import DiskMedium, FileOps
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.application import TimeSeriesStore
from gregoreo.ingest.application.config import Retention
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.stores import events_from, holds, leave_in_force, locked_reader, log_of, with_log

TEMP = {"__name__": "temp"}
TEMP_A, TEMP_B = {**TEMP, "host": "a"}, {**TEMP, "host": "b"}


def made[C: Check](kind: type[C], definition: bytes) -> C:
    """The check these bytes define, as a `kind`: a double that a `check_of` gives."""
    check = check_of(definition)
    made = kind(
        check.name,
        json.loads(definition)["matcher"],
        check.threshold,
        check.debounce,
        check.resolve_debounce,
        check.max_gap,
        check.independent_by,
    )
    assert canonical(made) == definition
    return made


class Fed(Check):
    """A check that notes what it is given: `told` the series it takes, as it hears of them, `samples` the
    LSN of each sample. `asked`: how many series it was asked about."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.told: list[int] = []
        self.samples: list[int] = []
        self.asked = 0

    @override
    def observes(self, labels: Labels) -> bool:
        self.asked += 1
        return super().observes(labels)

    @override
    def apply(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels) if super().observes(labels):
                self.told.append(series_id)
            case SampleAppended():
                self.samples.append(entry.lsn)
            case _:
                pass
        super().apply(entry)


class Lives:
    """A `check_of` that keeps every check it makes, in order: one for each life there is.

    `kinds` says what the next life of a definition is, `Fed` when it says nothing more."""

    def __init__(self, **kinds: Sequence[type[Fed]]) -> None:
        self.made: list[Fed] = []
        self._kinds = {name: list(each) for name, each in kinds.items()}

    def __call__(self, definition: bytes) -> Check:
        rest = self._kinds.get(json.loads(definition)["name"])
        check = made(rest.pop(0) if rest else Fed, definition)
        self.made.append(check)
        return check

    def samples(self) -> list[tuple[str, list[int]]]:
        """Of each life its identity and the LSNs of its samples, by the first of them."""
        return sorted(((c.identity, c.samples) for c in self.made), key=lambda one: one[1])


class Shard:
    """One data directory, and the store open on it. `start` closes the store that was open
    and starts another. Closing writes nothing, so the files are those a kill leaves."""

    def __init__(
        self, data: Path, *, segment_size: int = 64 << 20, retention: Retention | None = None
    ) -> None:
        self.data, self.now = data, 7
        self._segment_size, self._retention = segment_size, retention
        self._close: list[Callable[[], None]] = []
        self.store: TimeSeriesStore

    def __enter__(self) -> Shard:
        return self

    def __exit__(self, *_: object) -> None:
        self.stop()

    def stop(self) -> None:
        while self._close:
            self._close.pop()()

    def start(
        self,
        definitions: Mapping[str, bytes] | None = None,
        check_of: Callable[[bytes], Check] = check_of,
        *,
        ops: FileOps | None = None,
        full_read: bool = False,
    ) -> TimeSeriesStore:
        """`definitions`: what a bundle leaves in force once the store is open, None to leave
        what is. `full_read`: a start that replays every retained segment."""
        self.stop()
        medium = DiskMedium(self.data, base_of, ops=ops or FileOps())
        self._close.append(medium.close)
        reader = locked_reader(full_read=full_read)
        log = LogWriter(medium, self._segment_size, new_reader=reader)
        self._close.append(log.close)
        self.store = TimeSeriesStore(
            log,
            clock=lambda: self.now,
            retention=self._retention,
            check_of=check_of,
        )
        with_log(self.store, log, medium)
        return self.store if definitions is None else leave_in_force(self.store, definitions)

    def sample(self, at: int, value: float, labels: Mapping[str, str] = TEMP_A) -> int:
        """The LSN of a sample written now."""
        lsn = self.store.append(labels, at, value)
        assert lsn is not None
        return lsn

    def defined(self, name: str = "hot") -> int:
        """The LSN of the definition in force."""
        return self.snapshot().definitions[name].lsn

    def snapshot(self) -> Snapshot:
        return self.store.snapshot(log_of(self.store).segments()[-1].end)

    def decided(self, lsn: int) -> list[object]:
        """The decisions in the record of the sample at `lsn`, read back from the log."""
        return [e.event for e in events_from(log_of(self.store), lsn) if e.cause == lsn]

    def facts[E: DomainEvent](self, kind: type[E]) -> list[Recorded[E]]:
        """Every fact of a kind that the log retains."""
        return [e for e in events_from(log_of(self.store)) if holds(e, kind)]

    def owed(self) -> list[tuple[object, ...]]:
        """What is owed: an alert as (identity, its state, LSN, time, value, the host of its
        series), a closing as (identity, "closing", LSN)."""
        return [
            (f"{one.check}@{one.version}", "closing", one.lsn)
            if isinstance(one, CheckClosing)
            else (
                f"{one.check}@{one.version}",
                one.to_state.value,
                one.lsn,
                one.timestamp,
                one.value,
                dict(one.labels.pairs)["host"],
            )
            for one in self.store.owed
        ]

    def audited(self, lsn: int) -> list[AuditEntry]:
        return [entry for entry in self.store.audit() if entry.lsn == lsn]
