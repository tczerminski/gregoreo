"""What a log says is in force: a reference fold of its facts, and logs to fold.

A definition is held from its record until a config leaves its identity out, or until a roll
finds it not listed: a snapshot holds what its config lists and nothing else, so a definition
that waits for its config over a roll is forgotten, live and in every reading. It is in force
while the last config lists it. Takes no answer from the code under test but the facts.
"""

from typing import Any

from gregoreo.facts.domain import ConfigApplied, DomainEvent, Recorded
from gregoreo.facts.domain.audit import Audited
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.log_reader import LogReader
from gregoreo.facts.infrastructure.medium import Medium
from gregoreo.ingest.infrastructure.log_writer import LogWriter, empty_snapshot
from tests.check_facts import AT, UP
from tests.definitions_section import identity_of

type Definitions = dict[str, Recorded[CheckDefined]]
type Said = tuple[ConfigApplied | None, Definitions]
type Fact = tuple[bytes, int] | ConfigApplied


class InForce:
    def __init__(self, start: Snapshot | None = None) -> None:
        self.config = None if start is None else start.config
        self.held: Definitions = {} if start is None else dict(start.definitions)

    def met(self, entry: Recorded[Any]) -> None:
        event: DomainEvent = entry.event
        if isinstance(event, ConfigApplied):
            self.config = event
            self._forget_unlisted()
        elif isinstance(event, CheckDefined):
            self.held[event.identity] = Recorded(entry.lsn, event)

    def rolled(self) -> None:
        self._forget_unlisted()

    def _forget_unlisted(self) -> None:
        listed = () if self.config is None else self.config.identities
        self.held = {i: held for i, held in self.held.items() if i in listed}

    def said(self) -> Said:
        listed = () if self.config is None else self.config.identities
        return self.config, {i: held for i, held in sorted(self.held.items()) if i in listed}

    def snapshot(self, lsn: int) -> Snapshot:
        """What a roll asks for."""
        self.rolled()
        return snapshot_at(lsn, self.said())


def snapshot_at(lsn: int, said: Said) -> Snapshot:
    config, definitions = said
    return Snapshot(
        lsn, {}, (), empty_snapshot(lsn).open_alerts, {}, config, definitions=definitions
    )


def defined(definition: bytes = UP, at: int = AT) -> CheckDefined:
    return CheckDefined.of(definition, at)


def config_of(*definitions: bytes, at: int = AT) -> ConfigApplied:
    return ConfigApplied("", tuple(sorted(identity_of(d) for d in definitions)), at)


def append_fact(log: LogWriter, fact: Fact) -> list[Recorded[Any]]:
    """Append the fact, and audit it, as `ingest` does: retention deletes no segment before."""
    written: list[Recorded[Any]] = []
    if isinstance(fact, ConfigApplied):
        written += log.append(fact)
    else:
        written += log.append(defined(*fact))
    log.audit([Audited(entry.lsn, entry.event) for entry in written])
    return written


def state_of(medium: Medium, *, full_read: bool = False) -> Said:
    """What a reader of the log finds in force: the first snapshot it replays, then the facts
    from there on, and the start of each later segment."""
    reader = LogReader(medium, locked=False, full_read=full_read)
    try:
        _, events = reader.recover()
        in_force = InForce(reader.first_snapshot())
        rolls = reader.replay_starts()[1:]
        for entry in events:
            while rolls and rolls[0] <= entry.lsn:
                in_force.rolled()
                del rolls[0]
            in_force.met(entry)
        if rolls:
            in_force.rolled()
        return in_force.said()
    finally:
        reader.close()
