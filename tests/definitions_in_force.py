"""What a log says is in force: a reference fold of its facts, and logs to fold.

A definition is in force from its fact until another of its name, or a removal, that cites
it. Whether the log rolls between two facts, and where, changes nothing. Takes no answer from
the code under test but the facts.
"""

import dataclasses
from dataclasses import dataclass
from typing import Any

from gregoreo.facts.domain import DeliveryRestored, Recorded
from gregoreo.facts.domain.audit import Audited
from gregoreo.facts.domain.checks.definition import (
    CheckDefined,
    CheckRemoved,
    InvalidDefinition,
    check_of,
)
from gregoreo.facts.domain.events import CheckQuarantined, ErrorValue
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests.check_facts import AT, UP
from tests.stores import append_reported, holds

type Definitions = dict[str, Recorded[CheckDefined]]
"""By name, ascending."""


@dataclass(frozen=True)
class Gone:
    """The removal of whatever is in force under this name."""

    check: str
    at: int = AT


type Fact = tuple[bytes, int] | Gone | DeliveryRestored
"""A definition and its time, a removal, or a fact that is no check's."""


class InForce:
    def __init__(self, start: Snapshot | None = None) -> None:
        self.held: Definitions = {} if start is None else dict(start.definitions)
        # The LSN of the last removal met, 0 before the first.
        self.newest_end = 0 if start is None else start.newest_end

    def met(self, entry: Recorded[Any]) -> None:
        if holds(entry, CheckDefined):
            replaced = self.held.get(entry.event.check)
            assert entry.context == (() if replaced is None else (replaced.lsn,))
            self.held[entry.event.check] = entry
        elif holds(entry, CheckRemoved):
            ended = self.held.pop(entry.event.check)
            assert (ended.event.version, (ended.lsn,)) == (entry.event.version, entry.context)
            self.newest_end = entry.lsn

    def said(self) -> Definitions:
        return dict(sorted(self.held.items()))

    def snapshot(self, lsn: int) -> Snapshot:
        """What a roll asks for."""
        return rolled_at(lsn, self.said(), self.newest_end)


def snapshot_at(lsn: int, said: Definitions, newest_end: int = 0) -> Snapshot:
    """The definitions alone, for the bytes of their section. A log that has it is damaged."""
    alerts = empty_snapshot(lsn).open_alerts
    return Snapshot(lsn, {}, (), alerts, {}, definitions=said, newest_end=newest_end)


def rolled_at(lsn: int, said: Definitions, newest_end: int = 0) -> Snapshot:
    """What a store writes as it rolls, with these definitions and no series: of each check its
    section, or its quarantine if the bytes cannot run."""
    sections: dict[str, bytes] = {}
    out: list[Recorded[CheckQuarantined]] = []
    for entry in sorted(said.values(), key=lambda entry: entry.lsn):
        identity = entry.event.identity
        try:
            sections[identity] = check_of(entry.event.definition).snapshot()
        except InvalidDefinition as error:
            fact = CheckQuarantined(identity, entry.lsn, None, ErrorValue.of(error), AT)
            out.append(Recorded(entry.lsn + 1, fact))
    bare = snapshot_at(lsn, said, newest_end)
    return dataclasses.replace(bare, checks=sections, problems=tuple(out))


def defined(definition: bytes = UP, at: int = AT) -> CheckDefined:
    return CheckDefined.of(definition, at)


def append_fact(log: LogWriter, live: InForce, fact: Fact) -> Recorded[Any]:
    """Append the fact, and audit it, as `ingest` does: retention deletes no segment before.
    `live` says what the fact ends, and meets it."""
    entry: Recorded[Any]
    if isinstance(fact, Gone):
        ended = live.held[fact.check]
        removed = CheckRemoved(fact.check, ended.event.version, fact.at)
        entry = append_reported(log, removed, ended.lsn)
    elif isinstance(fact, DeliveryRestored):
        [entry] = log.append(fact)
    else:
        definition = defined(*fact)
        replaced = live.held.get(definition.check)
        cited = () if replaced is None else (replaced.lsn,)
        entry = append_reported(log, definition, *cited)
    log.audit([Audited(entry.lsn, entry.event, context=entry.context)])
    live.met(entry)
    return entry


def state_of(medium: Medium, *, full_read: bool = False) -> Definitions:
    """What a reader of the log finds in force: the first snapshot it replays, then the facts
    from there on."""
    reader = LogReader(medium, locked=False, full_read=full_read)
    try:
        _, events = reader.recover()
        in_force = InForce(reader.first_snapshot())
        for entry in events:
            in_force.met(entry)
        return in_force.said()
    finally:
        reader.close()
