"""A tenant's log: WAL segments and the series catalog over a medium (docs/adr/0025)."""

import struct
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass

from gregoreo.domain import ConfigApplied, Delivered, DomainEvent, Recorded, SeriesDefined
from gregoreo.infrastructure.event_log import (
    Encoded,
    EntryType,
    RecordType,
    decode_definition,
    decode_record,
    encode_definition,
    encode_events,
    event_lsns,
    pack_events,
    pack_fact,
)
from gregoreo.infrastructure.medium import Medium, RecordFile
from gregoreo.infrastructure.wal import MAX_PAYLOAD_SIZE, WalCorrupted

CATALOG = "series.catalog"
_SEGMENT_PREFIX, _SEGMENT_SUFFIX = "wal/", ".seg"
# A catalog entry: WAL_LSN, then the definition as the WAL stores it
# (SERIES_ID|LABELS_COUNT|labels, see event_log.py). The LSN says where the
# definition is in the log: recovery uses it to tell definitions whose
# segment is gone (only the catalog has them) from those it will meet in a
# segment, and to check that the two agree.
_LSN = struct.Struct("<Q")


def segment_name(start: int) -> str:
    # Zero-padded, so names sort like the LSNs they hold; 20 digits fit any u64.
    return f"{_SEGMENT_PREFIX}{start:020d}{_SEGMENT_SUFFIX}"


@dataclass(frozen=True)
class SegmentInfo:
    """One segment: LSNs [start, end). The active segment's end moves."""

    start: int
    end: int
    name: str


class TenantLog:
    """The store's EventLog over a medium: WAL segments plus the series catalog.

    Segments: the WAL cut into files named by their first LSN. LSNs stay the
    global byte offset across all of them, so nothing that holds an LSN
    changes meaning. The store calls `roll_if_needed` between batches; a
    segment that reached `segment_size` is closed and a new one started.
    Closed segments can be deleted, oldest first.

    Catalog: every series definition, with the LSN of its WAL record. The
    WAL record is written first, then the catalog record, both synced. The
    catalog may lag the WAL (a crash between the two), never lead it;
    recovery appends what it lacks. Once the catalog holds a segment's
    definitions, the segment can go and its series stay defined.
    """

    def __init__(self, medium: Medium, segment_size: int = 64 << 20) -> None:
        # Positive, so a segment that reached the limit holds a record and the
        # next one starts elsewhere: with 0 an empty segment would "roll" to
        # a file of the same name.
        if segment_size <= 0:
            raise ValueError("segment_size must be positive")
        self._medium = medium
        self._segment_size = segment_size
        self._files: dict[int, RecordFile] = {}  # start -> segment, oldest first
        self._catalog: RecordFile | None = None
        # WAL LSNs of the definitions the catalog holds. One int per series
        # ever defined, the same order of memory as the registry itself;
        # enough to reconcile and to check a deletion without rereading the
        # catalog file.
        self._cataloged: set[int] = set()

    @staticmethod
    def encode(events: Sequence[DomainEvent]) -> Encoded:
        """Encode one sample's events; ValueError if the WAL or the catalog can't hold them."""
        encoded = encode_events(events)
        # Checked here, before anything is written: a definition the catalog
        # can't hold, found only after its WAL record is durable, would leave
        # a series recovery can never catalog. A catalog entry is 7 bytes
        # longer than the WAL's (an LSN for the entry type), so a definition
        # that fits a WAL record may not fit a catalog record. Through the
        # store it always does (a definition comes with its sample's 26
        # bytes), but the log doesn't rely on its caller for that.
        for event in events:
            if isinstance(event, SeriesDefined):
                size = _LSN.size + len(encode_definition(event.series_id, event.labels))
                if size > MAX_PAYLOAD_SIZE:
                    raise ValueError("series definition too large for the catalog")
        return encoded

    @property
    def _active(self) -> RecordFile:
        return self._files[next(reversed(self._files))]

    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
        """Write a batch to the active segment; yields (index in batch, LSN of each
        event) once its record and the record's catalog entries are durable."""
        for indexes, payload in pack_events(batch):
            lsn = self._active.append(RecordType.EVENTS, payload)
            # WAL first, then the catalog, then the caller hears of it.
            # Options for the order: catalog first would let the catalog
            # hold a series the WAL never got (a crash in between), and
            # recovery couldn't tell it from corruption; WAL first leaves
            # the catalog behind at worst, and recovery repairs that from
            # the WAL. Yielding only after both means a caller never acts on
            # a definition recovery would still have to repair, though a
            # crash in between still raises to a caller whose batch is
            # durable: at least once, as everywhere else.
            entries = list(_definitions(batch, indexes, lsn))
            if entries:
                self._append_catalog(entries)
            yield from event_lsns(batch, indexes, lsn)

    def append[E: (Delivered, ConfigApplied)](self, event: E) -> list[Recorded[E]]:
        return [
            Recorded(self._active.append(rtype, payload), part)
            for rtype, payload, part in pack_fact(event)
        ]

    def roll_if_needed(self) -> bool:
        """Start a new segment if the active one reached the size limit.

        Called by the store between batches, never inside one, so a segment
        may exceed the limit by one batch. Options were cutting inside a
        batch (a record could not span files anyway, and a batch's records
        would sit in two segments) or a hard cap (rejecting or splitting
        batches early); the limit is a target for retention's granularity,
        not a quota, so the simplest rule won.
        """
        active = next(reversed(self._files))
        start = self._active.end
        if start - active < self._segment_size:
            return False
        segment = self._medium.open(segment_name(start), start)
        list(segment.recover())  # empty; sets its end
        self._files[start] = segment
        return True

    def segments(self) -> list[SegmentInfo]:
        """Retained segments, oldest first; the last one is active."""
        starts = list(self._files)
        ends = [*starts[1:], self._active.end]
        return [SegmentInfo(s, e, segment_name(s)) for s, e in zip(starts, ends, strict=True)]

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment; its series live on in the catalog."""
        if start == next(reversed(self._files)):
            raise ValueError("the active segment can't be deleted")
        # Oldest only: deleting one in the middle would leave a gap, and a gap
        # is what recovery reads as lost data.
        if start != next(iter(self._files)):
            raise ValueError(f"only the oldest segment can be deleted, not {start}")
        file = self._files[start]
        # Holds by construction (WAL, then catalog; recovery reconciles
        # before anything else runs). Checked anyway, with a raise rather
        # than an assert: the delete can't be undone, so the guard must hold
        # under `python -O` too. RuntimeError, not WalCorrupted: if it fails
        # the files are fine and this code is wrong.
        uncataloged = [
            r.lsn
            for r in _decode_all(file.read(start))
            if isinstance(r.event, SeriesDefined) and r.lsn not in self._cataloged
        ]
        if uncataloged:
            raise RuntimeError(f"segment {start} has definitions the catalog lacks: {uncataloged}")
        file.close()
        del self._files[start]
        self._medium.delete(segment_name(start))

    def recover(self) -> Iterator[Recorded[DomainEvent]]:
        """Catalog first, then every retained segment, oldest first.

        Yields the catalog's definitions whose segment is gone (LSN below the
        first retained segment), in LSN order, then every segment's events.
        A definition met in a segment but missing from the catalog is
        appended to it before the event is yielded.
        """
        self._catalog = self._medium.open(CATALOG)
        catalog: dict[int, SeriesDefined] = {}
        for _, rtype, payload in self._catalog.recover():
            for lsn, definition in decode_catalog(rtype, payload):
                if lsn in catalog:
                    raise WalCorrupted(f"catalog defines LSN {lsn} twice")
                catalog[lsn] = definition
        self._cataloged = set(catalog)

        starts = sorted(
            int(name[len(_SEGMENT_PREFIX) : -len(_SEGMENT_SUFFIX)])
            for name in self._medium.names()
            if name.startswith(_SEGMENT_PREFIX) and name.endswith(_SEGMENT_SUFFIX)
        ) or [0]
        self._files = {s: self._medium.open(segment_name(s), s) for s in starts}

        # Leading segments may be gone (retention deleted them); their series
        # are known from the catalog alone.
        for lsn in sorted(lsn for lsn in catalog if lsn < starts[0]):
            yield Recorded(lsn, catalog[lsn])

        seen: set[int] = set()
        for number, (start, file) in enumerate(self._files.items()):
            closed = number + 1 < len(starts)
            # Closed segments strictly: nobody writes to one after the roll,
            # so only the active segment can have been torn by a crash.
            # Invalid bytes in a closed one (a write to the wrong file, a bad
            # restore, disk damage) are corruption, and the file is left as
            # it is for whoever investigates.
            for lsn, rtype, payload in file.recover(strict=closed):
                events = list(decode_record(lsn, rtype, payload))
                missing = []
                for r in events:
                    if isinstance(r.event, SeriesDefined):
                        seen.add(r.lsn)
                        if r.lsn not in catalog:
                            entry = encode_definition(r.event.series_id, r.event.labels)
                            missing.append((r.lsn, entry))
                        elif catalog[r.lsn] != r.event:
                            raise WalCorrupted(f"catalog and segment disagree at LSN {r.lsn}")
                # Repaired per record, as the live path writes it: the catalog
                # stays in LSN order, and a crash in the middle of recovery
                # leaves a catalog the next recovery continues from.
                if missing:
                    self._append_catalog(missing)
                yield from events
            # A closed segment ends exactly where the next one starts. Less
            # means records are gone (its last ones, or a whole segment in
            # between): acknowledged data lost, so corruption.
            if closed and file.end != starts[number + 1]:
                raise WalCorrupted(f"segment {start} ends at {file.end}, not {starts[number + 1]}")
        # The catalog is written after the WAL, so it can't hold a definition
        # the retained log doesn't. If it does, one of them was damaged.
        if any(lsn >= starts[0] and lsn not in seen for lsn in catalog):
            raise WalCorrupted("catalog holds definitions the log doesn't")

    def read(self, start: int = 0) -> Iterator[Recorded[DomainEvent]]:
        """Events from `start`: the catalog's for deleted segments, then the segments'."""
        first = next(iter(self._files))
        if start < first:
            assert self._catalog is not None
            below = [
                (lsn, d)
                for _, rtype, payload in self._catalog.read()
                for lsn, d in decode_catalog(rtype, payload)
                if start <= lsn < first
            ]
            for lsn, definition in sorted(below, key=lambda e: e[0]):
                yield Recorded(lsn, definition)
        for info, file in zip(self.segments(), list(self._files.values()), strict=True):
            if info.end > start:
                yield from _decode_all(file.read(max(start, info.start)))

    def close(self) -> None:
        for file in self._files.values():
            file.close()
        if self._catalog is not None:
            self._catalog.close()

    def _append_catalog(self, entries: Iterable[tuple[int, bytes]]) -> None:
        # One record for one WAL record's definitions, as a rule; more only
        # when they don't fit, since a catalog entry is 7 bytes longer than
        # the WAL's (an LSN in place of an entry type). Each record is synced
        # before the next, as with every multi-record write.
        assert self._catalog is not None
        chunk: list[bytes] = []
        size = 0
        for lsn, definition in entries:
            entry = _LSN.pack(lsn) + definition
            # `chunk` non-empty: never an empty record, which the decoder
            # refuses (encode guarantees any single entry fits).
            if chunk and size + len(entry) > MAX_PAYLOAD_SIZE:
                self._catalog.append(RecordType.DEFINITIONS, b"".join(chunk))
                chunk, size = [], 0
            chunk.append(entry)
            size += len(entry)
            self._cataloged.add(lsn)
        self._catalog.append(RecordType.DEFINITIONS, b"".join(chunk))


def _definitions(
    batch: Sequence[Encoded], indexes: range, record_lsn: int
) -> Iterator[tuple[int, bytes]]:
    """(LSN, encoded definition) of each definition in one record of a batch.

    Sliced from the bytes just written rather than encoded again: what the
    catalog gets is then exactly what the WAL holds.
    """
    for index, lsns in event_lsns(batch, indexes, record_lsn):
        data, offsets = batch[index].data, batch[index].offsets
        ends = [*offsets[1:], len(data)]
        for start, end, lsn in zip(offsets, ends, lsns, strict=True):
            if data[start] == EntryType.DEFINITION:
                yield lsn, data[start + 1 : end]


def _decode_all(records: Iterable[tuple[int, int, bytes]]) -> Iterator[Recorded[DomainEvent]]:
    for lsn, rtype, payload in records:
        yield from decode_record(lsn, rtype, payload)


def encode_catalog(entries: Iterable[tuple[int, SeriesDefined]]) -> bytes:
    """A DEFINITIONS payload: (WAL LSN, definition) per entry."""
    return b"".join(_LSN.pack(lsn) + encode_definition(d.series_id, d.labels) for lsn, d in entries)


def decode_catalog(rtype: int, payload: bytes) -> list[tuple[int, SeriesDefined]]:
    """The (WAL LSN, definition) entries of one catalog record."""
    if rtype != RecordType.DEFINITIONS:
        raise WalCorrupted(f"unknown catalog record type {rtype}")
    if not payload:
        raise WalCorrupted("empty catalog record")
    pos, out = 0, []
    while pos < len(payload):
        if pos + _LSN.size > len(payload):
            raise WalCorrupted("truncated catalog entry")
        (lsn,) = _LSN.unpack_from(payload, pos)
        definition, pos = decode_definition(payload, pos + _LSN.size)
        out.append((lsn, definition))
    return out
