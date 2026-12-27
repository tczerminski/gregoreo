"""What a log and its audit say of the checks' definitions, read and folded without a store.

The oracle of the tests about the definitions `ingest` holds: a plain fold of the facts, by
the rule of docs/adr/0086. A definition is in force from its `CheckDefined` until another of
its name, or its `CheckRemoved`. The bytes are read by gregoreo's own reader of a whole log,
the rule is written again here.
"""

from collections.abc import Iterable
from dataclasses import dataclass

from gregoreo.facts.domain import DomainEvent, Recorded
from gregoreo.facts.domain.audit import AuditEntry, CheckDefinedEntry, CheckRemovedEntry
from gregoreo.facts.domain.checks import Check, Duration
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.snapshot import Snapshot
from gregoreo.facts.infrastructure.disk_medium import DiskMedium
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.ingest.infrastructure.log_writer import LogWriter
from tests.bundle_bytes import BUNDLE, Told, told_by
from tests.medium_tools import segment_start, segments
from tests.stores import copied, holds, locked_reader

type InForce = dict[str, Recorded[CheckDefined]]
type Fact = Recorded[CheckDefined] | Recorded[CheckRemoved]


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
            heads = [segment_start(name) for name in segments(medium)]
            return cls(first, sorted(heads), events, list(log.read_audit()))
        finally:
            log.close()

    @property
    def facts(self) -> list[Fact]:
        """The definitions and the removals retained, in the order of the log."""
        return [
            entry
            for entry in self.events
            if holds(entry, CheckDefined) or holds(entry, CheckRemoved)
        ]

    @property
    def said(self) -> list[tuple[int, DomainEvent]]:
        """`facts` without the LSNs they cite, to compare with the audit's."""
        return [(entry.lsn, entry.event) for entry in self.facts]

    @property
    def audited(self) -> list[tuple[int, DomainEvent]]:
        """The same facts as the audit has them, of the whole life of the log. Without what
        they cite: the audit keeps it of a definition alone. A version that another took the place of is no
        fact of its own: `ended` has those."""
        found: list[tuple[int, DomainEvent]] = []
        definitions = {entry.lsn for entry in self.audit if isinstance(entry, CheckDefinedEntry)}
        for entry in self.audit:
            match entry:
                case CheckDefinedEntry(lsn, defined, _):
                    found.append((lsn, defined))
                case CheckRemovedEntry(lsn, check, version, at) if lsn not in definitions:
                    found.append((lsn, CheckRemoved(check, version, at)))
                case _:
                    pass
        return found

    @property
    def ended(self) -> list[tuple[int, str]]:
        """The identities the audit says are gone, each with the LSN of the fact that ended
        it: its removal, or the definition that took its place."""
        return [
            (entry.lsn, f"{entry.check}@{entry.version}")
            for entry in self.audit
            if isinstance(entry, CheckRemovedEntry)
        ]

    @property
    def in_force(self) -> InForce:
        """By the log alone: what the oldest snapshot still says, then every fact."""
        return in_force(self.facts, self.first.definitions)

    @property
    def newest_end(self) -> int:
        """The LSN of the last removal, by the log alone; 0 if there never was one."""
        removals = [entry.lsn for entry in self.facts if holds(entry, CheckRemoved)]
        return max(removals, default=self.first.newest_end)

    @property
    def in_force_by_audit(self) -> InForce:
        """By the audit alone, which has every definition's LSN and the one it replaced."""
        held: InForce = {}
        for entry in self.audit:
            match entry:
                case CheckDefinedEntry(lsn, defined, context):
                    held[defined.check] = Recorded(lsn, defined, context=context)
                case CheckRemovedEntry(_, check, version, _):
                    if check in held and held[check].event.version == version:
                        del held[check]
                case _:
                    pass
        return dict(sorted(held.items()))


def records(medium: MemoryMedium | DiskMedium) -> list[tuple[int, int, list[Told]]]:
    """The BUNDLE records of the log's `.seg` files, each as its LSN, its AT and its facts, by
    the layout written in tests/bundle_bytes.py."""
    found = []
    for name in sorted(segments(medium)):
        if not name.endswith(".seg"):
            continue
        file = medium.open(name, segment_start(name))
        try:
            for lsn, kind, payload in file.recover():
                if kind == BUNDLE:
                    told = told_by(lsn, payload)
                    assert told is not None
                    found.append((lsn, *told))
        finally:
            file.close()
    return found


def in_force(facts: Iterable[Fact], held: InForce | None = None) -> InForce:
    """By name, in ascending order, each as a snapshot has it: whole, with what it
    replaced. A fact that cites anything but what is in force, or a removal of another version, is a fault
    of the log and fails here."""
    held = dict(held or {})
    for entry in facts:
        if holds(entry, CheckDefined):
            replaced = held.get(entry.event.check)
            assert entry.context == (() if replaced is None else (replaced.lsn,))
            held[entry.event.check] = entry
        elif holds(entry, CheckRemoved):
            ended = held.pop(entry.event.check)
            assert (ended.event.version, (ended.lsn,)) == (entry.event.version, entry.context)
    return dict(sorted(held.items()))
