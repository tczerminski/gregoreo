"""The audit's scanner: reads AUDIT records in file order into entries and
refuses an order the store never writes (docs/adr/0031, docs/adr/0049).

Its own module since audit_log.py, due to be split, grew past its ceiling;
audit_log.py imports it back, so `AuditScanner` is still importable from
there.
"""

from gregoreo.facts.domain import DropReason
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckDefinedEntry,
    CheckRemovedEntry,
    OperatorDropEntry,
    PhaseEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks.base import Cause
from gregoreo.facts.domain.checks.phases import edge_of
from gregoreo.facts.infrastructure.audit_codec import CHUNK, decode_audit_record, decode_write
from gregoreo.facts.infrastructure.decision_codec import CROSSING
from gregoreo.facts.infrastructure.event_log import RecordType
from gregoreo.facts.infrastructure.wal import WALCorrupted


class AuditScanner:
    """Reads AUDIT records in file order into entries, refusing what we never write.

    Order (docs/adr/0031): SOURCE_LSN never goes down. At one LSN there is
    at most one fact, first, then only the decisions it caused, each
    after the one before in delivery order: several decisions of one
    sample, a drop's closings, a definition's closing of the version before
    it and its announcements. A
    removal that stands first at its LSN is the fact itself, and decides
    nothing more. So a repeated entry, a fact twice, or a decision without
    its cause is damage.

    Public because the follower reads with it too (audit_follower.py): one
    definition of what a valid audit is, for the recovery that cuts and the
    reader that never does.
    """

    def __init__(self) -> None:
        self.last = -1  # the SOURCE_LSN of the last whole write's last entry
        # The first record of a write whose last record hasn't come, if any.
        self.unfinished_at: int | None = None
        self._parts: list[bytes] = []
        self._lsn = -1
        self._rank: tuple[object, ...] = (0,)
        self._fact: AuditEntry | None = None
        self._previous: AuditEntry | None = None

    def feed(self, record_lsn: int, rtype: int, payload: bytes) -> list[AuditEntry]:
        """The entries of the write this record completes, if it does."""

        def _rank(entry: AuditEntry) -> tuple[object, ...]:
            """Where an entry goes among those of its SOURCE_LSN: the fact first, then the
            decisions in the store's delivery order: a check's closing, then
            per identity its series' phase entries (by series), then its alert's
            transitions (by group). Phase before transition because a series' edge
            is what moves its group's alert (FIRED fires it, RESOLVED resolves it),
            as the WAL records them (decision_codec.CanonicalOrder)."""
            match entry:
                case CheckRemovedEntry():
                    return (1, 0, f"{entry.check}@{entry.version}", ())
                case PhaseEntry():
                    return (1, 1, f"{entry.check}@{entry.version}", 0, entry.series.pairs)
                case TransitionEntry():
                    return (1, 1, f"{entry.check}@{entry.version}", 1, entry.group.pairs)
                case _:
                    return (0,)

        if rtype != RecordType.AUDIT:
            raise WALCorrupted(f"record of type {rtype} in the audit log")
        more, chunk = decode_audit_record(payload)
        if not self._parts:
            self.unfinished_at = record_lsn
        self._parts.append(chunk)
        if more:
            if len(chunk) != CHUNK:
                raise WALCorrupted(f"audit record {record_lsn} cut where the encoder never cuts")
            return []

        # The write is whole: its entries, each checked in order.
        def _order(entry: AuditEntry) -> None:
            rank = _rank(entry)
            if entry.lsn < self._lsn or (entry.lsn == self._lsn and rank <= self._rank):
                raise WALCorrupted(f"audit entries out of order at LSN {entry.lsn}")
            if entry.lsn != self._lsn:
                alone = isinstance(entry, CheckRemovedEntry)
                self._fact = entry if alone or not rank[0] else None
            self._lsn, self._rank = entry.lsn, rank
            if isinstance(entry, CheckRemovedEntry | PhaseEntry | TransitionEntry) and not _caused(
                entry
            ):
                raise WALCorrupted(
                    f"an audit decision at LSN {entry.lsn} without the record that caused it"
                )
            if not _phased(entry):
                raise WALCorrupted(
                    f"an alert transition at LSN {entry.lsn} without its phase entry"
                )
            self._previous = entry

        def _phased(entry: AuditEntry) -> bool:
            """Whether a sample's alert transition comes right after its series' phase
            entry (the scanner's previous one), of its identity, crossing FIRING the
            same way (anything else: True).

            The store audits a sample's decisions as the WAL records them (docs/adr/0049),
            where the decoder holds an alert change to the phase change before it, so a
            transition without one is damage. A drop's or a definition's transition is
            derived and needs none."""
            if not (isinstance(entry, TransitionEntry) and entry.sample is not None):
                return True
            previous = self._previous
            return (
                isinstance(previous, PhaseEntry)
                and (previous.lsn, previous.check, previous.version, previous.series)
                == (entry.lsn, entry.check, entry.version, entry.sample.labels)
                and CROSSING.get(edge_of(previous.from_phase, previous.to_phase, previous.cause))
                == (entry.from_state, entry.to_state)
            )

        def _caused(decision: CheckRemovedEntry | PhaseEntry | TransitionEntry) -> bool:
            """Whether the fact at a decision's LSN (None: none, a sample's) is what decided it."""
            fact = self._fact
            match decision:
                case CheckRemovedEntry():
                    if isinstance(fact, CheckDefinedEntry):
                        defined = fact.defined
                        # A name's first definition cites none, and ended none.
                        return (
                            bool(fact.context)
                            and decision.check == defined.check
                            and decision.version != defined.version
                        )
                    return fact is decision
                case TransitionEntry(cause=Cause.CHECK_DEFINED):
                    return (
                        isinstance(fact, CheckDefinedEntry)
                        and f"{decision.check}@{decision.version}" == fact.defined.identity
                    )
                case TransitionEntry(cause=Cause.SAMPLE) | PhaseEntry(cause=Cause.SAMPLE):
                    return fact is None
                case (
                    TransitionEntry(drop=drop) | PhaseEntry(drop=drop)
                ):  # pragma: no branch (the three decision kinds are every decision)
                    # A drop's decision: its entry carries the drop (`drop`).
                    if isinstance(fact, OperatorDropEntry):
                        return (
                            drop is not None
                            and drop.reason is DropReason.OPERATOR
                            and drop.note == fact.note
                        )
                    return (
                        isinstance(fact, TTLDropEntry)
                        and drop is not None
                        and drop.reason is DropReason.TTL
                    )

        # A record's chunk is never empty, so the stream holds an entry at least.
        entries = decode_write(b"".join(self._parts))
        self._parts, self.unfinished_at = [], None
        for entry in entries:
            _order(entry)
        self.last = entries[-1].lsn
        return entries

    def forget_unfinished(self) -> None:
        """Drop the parts of a write whose last record hasn't come. For a reader
        that will read that write again from its first record, once more of it is
        there; recovery never calls it (it cuts such a write)."""
        self._parts, self.unfinished_at = [], None
