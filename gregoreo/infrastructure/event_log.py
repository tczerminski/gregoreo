import struct
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from enum import IntEnum

from gregoreo.application.delivery import Delivered
from gregoreo.application.store import LogEvent
from gregoreo.domain import (
    DomainEvent,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted, WriteAheadLog


class RecordType(IntEnum):
    # 0 and 1 were records of a single sample and a single definition, before
    # group commit; no log written with them exists, so they are not read.
    #
    # Not a domain event: how far delivery of check transitions got
    # (docs/adr/0009). It lives in the same log, not in a file of its own (we
    # had a cursor file first: temp file, sync, rename, directory sync). One
    # file means one durability mechanism and nothing to keep in step with
    # the log; it also puts delivery into the same trace as the decisions.
    # Cost: a synced record per delivery round, and log readers must skip a
    # type that isn't data.
    DELIVERED = 2
    # Domain events, one or many: a batch of samples and the definitions of
    # their new series, under one CRC and one sync (docs/adr/0013). A single
    # append is a batch of one, so there is one write path.
    EVENTS = 3


class EntryType(IntEnum):
    """What one entry inside an EVENTS record is."""

    SAMPLE = 0
    DEFINITION = 1


# Inside an EVENTS payload, entries follow each other: TYPE u8, then the entry.
#
# An event's LSN is the file offset of its entry, inside the record: unique,
# increasing, and pointing at exactly the bytes the event came from, like a
# record's LSN does. Options were the record's LSN for every event of the
# batch (two samples of one series in a batch would then share an LSN, and
# (check, series, lsn) would no longer identify a transition) or a record
# LSN plus an index (a second number every consumer would have to carry).
_U8 = struct.Struct("<B")
# SERIES_ID|TIMESTAMP|VALUE
_SAMPLE = struct.Struct("<QQd")
# SERIES_ID|LABELS_COUNT, then LABELS_COUNT x (NAME_LEN|NAME|VALUE_LEN|VALUE)
#
# Samples carry a numeric series ID, not their labels: labels are written
# once, in the definition, so a sample entry stays 25 bytes however many
# labels the series has. The price is that a sample can't be decoded without
# the definitions before it, which is why the registry is rebuilt first.
# u8 lengths cap names and values at 255 bytes; Prometheus has no such
# limit, so u16 may turn out to be the honest choice (an open question).
_DEFINITION = struct.Struct("<QB")
# UP_TO: the highest LSN up to which every transition went out. Signed, as
# -1 means nothing yet. A single position rather than one record per
# transition: delivery is in LSN order, so a position says everything, and
# the log doesn't grow with every notification.
_DELIVERED = struct.Struct("<q")


@dataclass(frozen=True, slots=True)
class Encoded:
    """The entries of one sample's events, and where each event starts in them."""

    data: bytes
    offsets: tuple[int, ...]


class WalEventLog:
    """Persists the store's events (domain events and Delivered) as WAL records."""

    def __init__(self, wal: WriteAheadLog) -> None:
        self._wal = wal

    def encode(self, events: Sequence[DomainEvent]) -> Encoded:
        """Encode the events of one sample, or raise ValueError if they can't be."""
        parts, offsets, size = [], [], 0
        for event in events:
            entry = _encode_entry(event)
            offsets.append(size)
            parts.append(entry)
            size += len(entry)
        if size > MAX_PAYLOAD_SIZE:
            raise ValueError("WAL - one sample's events exceed a record")
        return Encoded(b"".join(parts), tuple(offsets))

    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
        """Write a batch; yields (index in batch, LSN of each event) once durable.

        A batch normally is one record and one sync. One that doesn't fit a
        record is cut, between samples, into several, each synced before the
        next is written: several unsynced records could reach the disk out of
        order and break recovery's torn-tail rule (docs/adr/0003). Results
        come record by record, so a caller never acts on what isn't durable.
        """
        start = 0
        while start < len(batch):
            stop, size = start, 0
            while stop < len(batch) and size + len(batch[stop].data) <= MAX_PAYLOAD_SIZE:
                size += len(batch[stop].data)
                stop += 1
            payload = b"".join(e.data for e in batch[start:stop])
            base = self._wal.append(RecordType.EVENTS, payload) + HEADER_SIZE
            offset = 0
            for index in range(start, stop):
                encoded = batch[index]
                yield index, [base + offset + o for o in encoded.offsets]
                offset += len(encoded.data)
            start = stop

    def append(self, event: Delivered) -> int:
        return self._wal.append(RecordType.DELIVERED, _DELIVERED.pack(event.up_to))

    def recover(self) -> Iterator[Recorded[LogEvent]]:
        for lsn, rtype, payload in self._wal.recover():
            yield from _decode(lsn, rtype, payload)

    def read(self, start: int = 0) -> Iterator[Recorded[LogEvent]]:
        for lsn, rtype, payload in self._wal.read(start):
            yield from _decode(lsn, rtype, payload)

    def close(self) -> None:
        self._wal.close()


def _encode_entry(event: DomainEvent) -> bytes:
    match event:
        case SampleAppended(series_id, Sample(timestamp, value)):
            try:
                packed = _SAMPLE.pack(series_id, timestamp, value)
            except struct.error as error:  # a negative or huge timestamp
                raise ValueError(f"sample can't be encoded: {error}") from None
            return _U8.pack(EntryType.SAMPLE) + packed
        case SeriesDefined(series_id, labels):
            return _U8.pack(EntryType.DEFINITION) + _encode_definition(series_id, labels)
    raise TypeError(f"unsupported event {event!r}")


def _decode(lsn: int, rtype: int, payload: bytes) -> Iterator[Recorded[LogEvent]]:
    match rtype:
        case RecordType.DELIVERED:
            if len(payload) != _DELIVERED.size:
                raise WalCorrupted("bad delivered record")
            (up_to,) = _DELIVERED.unpack(payload)
            yield Recorded(lsn, Delivered(up_to))
        case RecordType.EVENTS:
            base, pos = lsn + HEADER_SIZE, 0
            if not payload:
                raise WalCorrupted("empty events record")
            while pos < len(payload):
                entry_lsn = base + pos
                (etype,) = _U8.unpack_from(payload, pos)
                pos += _U8.size
                match etype:
                    case EntryType.SAMPLE:
                        if pos + _SAMPLE.size > len(payload):
                            raise WalCorrupted("truncated sample")
                        series_id, timestamp, value = _SAMPLE.unpack_from(payload, pos)
                        pos += _SAMPLE.size
                        event = SampleAppended(SeriesId(series_id), Sample(timestamp, value))
                    case EntryType.DEFINITION:
                        event, pos = _decode_definition(payload, pos)
                    case _:
                        raise WalCorrupted(f"unknown entry type {etype}")
                yield Recorded(entry_lsn, event)
        case _:
            raise WalCorrupted(f"unknown record type {rtype}")


def _encode_definition(series_id: SeriesId, labels: Labels) -> bytes:
    if len(labels.pairs) > 0xFF:
        raise ValueError("too many labels")
    parts = [_DEFINITION.pack(series_id, len(labels.pairs))]
    for name, value in labels.pairs:
        for s in (name, value):
            raw = s.encode("utf-8")
            if len(raw) > 0xFF:
                raise ValueError(f"label too long: {s!r}")
            parts.append(_U8.pack(len(raw)))
            parts.append(raw)
    return b"".join(parts)


def _decode_definition(payload: bytes, pos: int) -> tuple[SeriesDefined, int]:
    """Decode a definition starting at `pos`; returns it and where the next entry starts."""
    if pos + _DEFINITION.size > len(payload):
        raise WalCorrupted("truncated definition")
    series_id, count = _DEFINITION.unpack_from(payload, pos)
    pos += _DEFINITION.size
    pairs = []
    for _ in range(count):
        pair = []
        for _ in range(2):
            if pos >= len(payload):
                raise WalCorrupted("truncated definition")
            (n,) = _U8.unpack_from(payload, pos)
            pos += _U8.size
            raw = payload[pos : pos + n]
            if len(raw) != n:
                raise WalCorrupted("truncated definition")
            pair.append(raw.decode("utf-8"))
            pos += n
        pairs.append((pair[0], pair[1]))
    return SeriesDefined(SeriesId(series_id), Labels(tuple(pairs))), pos
