"""What a log and its audit say of the checks' definitions, read and folded without a store.

The oracle of the tests about the definitions `ingest` holds: a plain fold of the facts, by
the rule of docs/adr/0085. A definition is held from its record until a `ConfigApplied`
leaves its identity out, and it is in force while the last `ConfigApplied` lists it. One that
no config lists yet is forgotten where the log rolls: the snapshot there has only those in
force. The
bytes are read by gregoreo's own reader of a whole log, the rule is written again here.
"""

from collections import deque
from collections.abc import Iterable
from dataclasses import dataclass

from gregoreo.facts.domain import ConfigApplied, DomainEvent, Recorded
from gregoreo.facts.domain.audit import AuditEntry, CheckDefinedEntry, ConfigEntry
from gregoreo.facts.domain.checks import Check, Duration
from gregoreo.facts.domain.checks.definition import CheckDefined
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import base_of
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.stores import copied, holds, locked_reader

type InForce = dict[str, Recorded[CheckDefined]]
type Fact = Recorded[CheckDefined] | Recorded[ConfigApplied]


def up() -> Check:
    """The check `UP` defines (tests/check_facts.py)."""
    return Check("up", {"__name__": "up"}, 0.5)


def cpu(threshold: float) -> Check:
    """The check `CPU_90` defines, and at 80.0 `CPU_80`."""
    return Check("cpu_high", {"job": "api"}, threshold, debounce=Duration(10_000))


@dataclass(frozen=True)
class Kept:
    """A whole log: the oldest retained segment's snapshot, the LSN each segment starts at,
    every retained event, and the audit."""

    first: Snapshot
    heads: list[int]
    events: list[Recorded[DomainEvent]]
    audit: list[AuditEntry]

    @classmethod
    def of(cls, medium: MemoryMedium | DiskMedium) -> Kept:
        """Read from a copy of a memory medium, so the store on it goes on. A disk's is read
        in place: give a copy if a crash left it unfinished and it must stay so."""
        log = LogWriter(
            copied(medium) if isinstance(medium, MemoryMedium) else medium,
            new_reader=locked_reader(full_read=True),
        )
        try:
            _, replay = log.recover()
            first = log.first_snapshot()
            events = list(replay)
            heads = [base_of(name) for name in medium.names() if name.startswith("wal/")]
            return cls(first, sorted(heads), events, list(log.read_audit()))
        finally:
            log.close()

    @property
    def facts(self) -> list[Fact]:
        """The definitions and the configs retained, in the order of the log."""
        return [
            entry
            for entry in self.events
            if holds(entry, CheckDefined) or holds(entry, ConfigApplied)
        ]

    @property
    def audited(self) -> list[Fact]:
        """The same facts as the audit has them, of the whole life of the log."""
        found: list[Fact] = []
        for entry in self.audit:
            match entry:
                case CheckDefinedEntry(lsn, defined):
                    found.append(Recorded(lsn, defined))
                case ConfigEntry(lsn, config):
                    found.append(Recorded(lsn, config))
                case _:
                    pass
        return found

    @property
    def in_force(self) -> InForce:
        """By the log alone: what the oldest snapshot still says, then every fact."""
        return in_force(self.facts, self.heads, self.first.definitions, self.first.config)

    @property
    def undefined(self) -> list[tuple[int, str]]:
        """Each retained config's LSN, with an identity it lists that nothing before it
        defines: neither a record nor the oldest snapshot."""
        held = set(self.first.definitions)
        missing = []
        for entry in self.facts:
            if holds(entry, CheckDefined):
                held.add(entry.event.identity)
            elif holds(entry, ConfigApplied):
                missing += [(entry.lsn, one) for one in entry.event.identities if one not in held]
                held &= set(entry.event.identities)
        return missing

    @property
    def in_force_by_audit(self) -> InForce:
        return in_force(self.audited, self.heads)


def in_force(
    facts: Iterable[Fact],
    heads: Iterable[int],
    held: InForce | None = None,
    config: ConfigApplied | None = None,
) -> InForce:
    """By identity, in ascending order."""
    held, ahead = dict(held or {}), deque(heads)
    listed = frozenset(config.identities if config else ())
    for entry in facts:
        while ahead and ahead[0] <= entry.lsn:
            ahead.popleft()
            held = {identity: held[identity] for identity in listed & held.keys()}
        if holds(entry, CheckDefined):
            held[entry.event.identity] = entry
        elif holds(entry, ConfigApplied):
            listed = frozenset(entry.event.identities)
            held = {identity: held[identity] for identity in listed & held.keys()}
    return {identity: held[identity] for identity in sorted(listed & held.keys())}
