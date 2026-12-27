"""An alert's episode as the shard view folds it: its address, its facts with
their places in audit.log, and its deliveries (gregoreo/query/domain/shard_view.py).

Apart from the fold so each module stays one responsibility: this one is
what an episode is and how it is named; the fold is how entries become one.
"""

from dataclasses import dataclass, field
from hashlib import sha256
from typing import Literal

from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckRemovedEntry,
    DeliveredEntry,
    TransitionEntry,
)
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.owed import name_of

type ClosedBy = Literal["sample", "drop", "defined", "removed"]
"""What closed an alert: a sample, the drop of its last firing series, a definition that gave
its check another version, or its check's removal."""


def group_key(labels: Labels) -> str:
    """A stable, URL-safe name for an alert's group: the first 16 hex characters of
    the sha256 of the labels' canonical encoding.

    Why a hash and not the labels in the URL: a group's labels can hold any
    characters (`/`, `?`, `#`, `%`, spaces, non-ASCII), and quoting them gives
    URLs as long as the labels and different spellings of one group (an
    encoder's choice of what to escape). Options were the quoted labels (long,
    ambiguous), an index into the view (changes with what the view holds, so
    a bookmark breaks at a restart) or this: fixed length, always the same for
    the same labels. 16 hex characters are 64 bits: two groups of one check
    collide with probability about n²/2⁶⁵, nothing for the groups of a check.

    The encoding is each name and value as UTF-8 with its byte length before
    it, so no two label sets encode alike ("ab"="c" and "a"="bc" would,
    concatenated). `surrogatepass`: a lone surrogate is encoded rather than
    raising; it never comes from the wire, but a key must exist for any
    Labels a test or a decoder builds.
    """
    digest = sha256()
    for name, value in labels.pairs:
        for text in (name, value):
            data = text.encode("utf-8", "surrogatepass")
            digest.update(len(data).to_bytes(4, "big"))
            digest.update(data)
    return digest.hexdigest()[:16]


@dataclass(frozen=True, slots=True)
class Position:
    """Where an entry held by the view is in audit.log: `offset`, the offset of
    the write it came in (its reader says the offset of each write), and `index`, its place
    in that write (entries of one write share an offset). `also_at`: for a
    delivery, the (offset, index) of each Delivered entry that repeated it
    (at least once: it was sent again), oldest first; empty otherwise.
    Places, not LSNs, as for the entry itself: a reader can read each repeat
    back from the file, and its LSN with it.

    Why positions while the entries themselves are held: the view keeps
    every entry it shows in RAM for now, which keeps the fold readable and
    its answers plain values. The audit is never deleted, so that memory
    grows with it; with a position beside each entry a later layer can hold
    only the positions and read a page of entries back from the file,
    without a change to the fold's shape. Options were offsets alone (an
    entry inside a write of many could not be found again), the entries
    alone (a redesign the day RAM runs short) or both (this).
    """

    offset: int
    index: int
    also_at: tuple[tuple[int, int], ...] = ()


# Frozen (its list still grows), so Held is covariant in its entry's type: an
# episode's deliveries are Held[DeliveredEntry], and one is also a check's
# fact, a Held[AuditEntry].
@dataclass(frozen=True, slots=True)
class Held[E: AuditEntry]:
    """An entry while it is held, with its place; `also_at` grows with repeats."""

    entry: E
    offset: int
    index: int
    also_at: list[tuple[int, int]] = field(default_factory=list)

    def position(self) -> Position:
        return Position(self.offset, self.index, tuple(self.also_at))


@dataclass(frozen=True, slots=True)
class Episode:
    """One alert, from the FIRING that opened it to what closed it, with its facts.

    Addressed by (check, group_key, opening_lsn): a group fires again as a new
    episode. `opening` is the FIRING that opened it, set when the episode is
    made, so no reader finds it again among `facts` (where it is the
    first). `definition` is the LSN of the definition that was in force there, the
    one that judged it until it closed (docs/adr/0089); None when the audit holds none.
    By LSN and not by identity, as two definitions may share one. `facts`: its
    transitions, the removal that closed it, or the definition that did with the
    closing of the version before, and the evidence of it (see
    gregoreo/query/domain/shard_view.py), in audit order. `deliveries`: each Delivery
    of its decisions, one receipt per entry, or none in the entry of a delivery to
    nobody (see `ShardView.apply`'s `_deliver`). `positions` and `delivery_positions`, parallel
    to them, say where each is in audit.log.
    """

    check: str
    version: str
    group: Labels
    group_key: str
    opening: TransitionEntry
    definition: int | None
    # What closed it, its LSN and its cause: one value, both or neither.
    closing: tuple[int, ClosedBy] | None
    facts: tuple[AuditEntry, ...]
    positions: tuple[Position, ...]
    deliveries: tuple[DeliveredEntry, ...]
    delivery_positions: tuple[Position, ...]

    @property
    def opening_lsn(self) -> int:
        return self.opening.lsn

    @property
    def closing_lsn(self) -> int | None:
        return None if self.closing is None else self.closing[0]

    @property
    def closed_by(self) -> ClosedBy | None:
        return None if self.closing is None else self.closing[1]

    @property
    def notifications(self) -> list[NotificationName]:
        """The names of its decisions' notifications, in audit order: at least the
        opening's."""
        return [
            name_of(fact)
            for fact in self.facts
            if isinstance(fact, TransitionEntry | CheckRemovedEntry)
        ]


@dataclass(slots=True)
class EpisodeRecord:
    """An Episode while it is folded: lists that grow in O(1)."""

    check: str
    version: str
    group: Labels
    key: str
    opening: TransitionEntry
    definition: int | None
    # What closed it, its LSN and its cause: one value, so the two are set together.
    closing: tuple[int, ClosedBy] | None = None
    facts: list[Held[AuditEntry]] = field(default_factory=list)
    # Each holds its `Delivered`'s entry with one delivery to one receiver
    # (`ShardView.apply`'s `_deliver`).
    deliveries: list[Held[DeliveredEntry]] = field(default_factory=list)

    @property
    def opening_lsn(self) -> int:
        return self.opening.lsn

    def answer(self) -> Episode:
        return Episode(
            self.check,
            self.version,
            self.group,
            self.key,
            self.opening,
            self.definition,
            self.closing,
            tuple(held.entry for held in self.facts),
            tuple(held.position() for held in self.facts),
            tuple(held.entry for held in self.deliveries),
            tuple(held.position() for held in self.deliveries),
        )
