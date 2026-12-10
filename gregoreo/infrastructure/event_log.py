import struct
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from enum import IntEnum

from gregoreo.domain import (
    Delivered,
    Delivery,
    DomainEvent,
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.domain.checks import CheckState
from gregoreo.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WalCorrupted, WriteAheadLog


class RecordType(IntEnum):
    # 0 and 1 were records of a single sample and a single definition, before
    # group commit; 2 was a delivery position alone, before deliveries became
    # domain facts. No log written with them exists, so they are not read.
    #
    # Domain events, one or many: a batch of samples and the definitions of
    # their new series, under one CRC and one sync (docs/adr/0013). A single
    # append is a batch of one, so there is one write path.
    EVENTS = 3
    # A delivery round: what went out, to whom, how, where and when, and how
    # far delivery got (docs/adr/0017; the position alone was docs/adr/0009).
    # In the same log, not a file of its own (we had a cursor file first):
    # one durability mechanism, and delivery in the same trace as the
    # decisions it delivers.
    DELIVERED = 4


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
# DELIVERED payload: UP_TO|COUNT, then COUNT deliveries.
# UP_TO: the highest LSN up to which every transition went out; -1 for none
# (nothing yet, or a leading part of a round that needed several records).
_DELIVERED = struct.Struct("<qI")
# One delivery: CHECK, then SERIES_ID|LSN|STATE|AT, then RECIPIENT, CHANNEL,
# TARGET, REFERENCE. Strings are u16 length + UTF-8: a target can be a URL,
# longer than the u8 that caps label names. A delivery is written once per
# notification, not per sample, so its size matters little.
_DELIVERY = struct.Struct("<QqBq")
_U16 = struct.Struct("<H")
# Explicit codes, not the enum's order or values: renaming or reordering a
# state in code must not change what old records mean.
_STATE_CODE = {CheckState.OK: 0, CheckState.PENDING: 1, CheckState.FIRING: 2}
_CODE_STATE = {code: state for state, code in _STATE_CODE.items()}


@dataclass(frozen=True, slots=True)
class Encoded:
    """The entries of one sample's events, and where each event starts in them."""

    data: bytes
    offsets: tuple[int, ...]


class WalEventLog:
    """Persists the store's domain events as WAL records."""

    def __init__(self, wal: WriteAheadLog) -> None:
        self._wal = wal

    @staticmethod
    def encode(events: Sequence[DomainEvent]) -> Encoded:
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

    def append(self, event: Delivered) -> list[Recorded[Delivered]]:
        """Write a delivery round; one record, or several if it doesn't fit one.

        Each record is synced before the next, as with samples. Only the last
        carries the position; the ones before carry -1. A crash between them
        leaves the position where it was, so the round is delivered again:
        at least once, never a position ahead of the facts.
        """
        entries = [_encode_delivery(d) for d in event.deliveries]
        limit = MAX_PAYLOAD_SIZE - _DELIVERED.size
        chunks: list[list[int]] = [[]]
        size = 0
        for index, entry in enumerate(entries):
            if len(entry) > limit:
                raise ValueError("WAL - one delivery exceeds a record")
            if size + len(entry) > limit:
                chunks.append([])
                size = 0
            chunks[-1].append(index)
            size += len(entry)
        written = []
        for number, chunk in enumerate(chunks):
            up_to = event.up_to if number == len(chunks) - 1 else -1
            payload = _DELIVERED.pack(up_to, len(chunk)) + b"".join(entries[i] for i in chunk)
            lsn = self._wal.append(RecordType.DELIVERED, payload)
            part = Delivered(up_to, tuple(event.deliveries[i] for i in chunk))
            written.append(Recorded(lsn, part))
        return written

    def recover(self) -> Iterator[Recorded[DomainEvent]]:
        for lsn, rtype, payload in self._wal.recover():
            yield from _decode(lsn, rtype, payload)

    def read(self, start: int = 0) -> Iterator[Recorded[DomainEvent]]:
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


def _encode_str(s: str) -> bytes:
    raw = s.encode("utf-8")
    if len(raw) > 0xFFFF:
        raise ValueError(f"string too long for the log: {s[:40]!r}...")
    return _U16.pack(len(raw)) + raw


def _encode_delivery(d: Delivery) -> bytes:
    return b"".join(
        (
            _encode_str(d.check),
            _DELIVERY.pack(d.series_id, d.lsn, _STATE_CODE[d.state], d.at),
            _encode_str(d.recipient),
            _encode_str(d.channel),
            _encode_str(d.target),
            _encode_str(d.reference),
        )
    )


def _decode_str(payload: bytes, pos: int) -> tuple[str, int]:
    if pos + _U16.size > len(payload):
        raise WalCorrupted("truncated delivery")
    (length,) = _U16.unpack_from(payload, pos)
    pos += _U16.size
    if pos + length > len(payload):
        raise WalCorrupted("truncated delivery")
    try:
        return payload[pos : pos + length].decode("utf-8"), pos + length
    except UnicodeDecodeError:
        raise WalCorrupted("bad delivery string") from None


def _decode_delivered(payload: bytes) -> Delivered:
    if len(payload) < _DELIVERED.size:
        raise WalCorrupted("bad delivered record")
    up_to, count = _DELIVERED.unpack_from(payload)
    pos, deliveries = _DELIVERED.size, []
    for _ in range(count):
        check, pos = _decode_str(payload, pos)
        if pos + _DELIVERY.size > len(payload):
            raise WalCorrupted("truncated delivery")
        series_id, lsn, code, at = _DELIVERY.unpack_from(payload, pos)
        pos += _DELIVERY.size
        if code not in _CODE_STATE:
            raise WalCorrupted(f"unknown check state {code}")
        recipient, pos = _decode_str(payload, pos)
        channel, pos = _decode_str(payload, pos)
        target, pos = _decode_str(payload, pos)
        reference, pos = _decode_str(payload, pos)
        state = _CODE_STATE[code]
        deliveries.append(
            Delivery(
                check, SeriesId(series_id), lsn, state, recipient, channel, target, reference, at
            )
        )
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in delivered record")
    return Delivered(up_to, tuple(deliveries))


def _decode(lsn: int, rtype: int, payload: bytes) -> Iterator[Recorded[DomainEvent]]:
    match rtype:
        case RecordType.DELIVERED:
            yield Recorded(lsn, _decode_delivered(payload))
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
            try:
                pair.append(raw.decode("utf-8"))
            except UnicodeDecodeError:
                raise WalCorrupted("bad label string") from None
            pos += n
        pairs.append((pair[0], pair[1]))
    # Labels checks its own invariant (sorted, unique names) with ValueError,
    # right for a caller building labels; here it means the bytes are not
    # what we wrote, so it is corruption like any other bad field. Found by
    # the fuzz test (tests/test_fuzz_decoders.py), as was the UTF-8 case.
    try:
        labels = Labels(tuple(pairs))
    except ValueError:
        raise WalCorrupted("labels not sorted or not unique") from None
    return SeriesDefined(SeriesId(series_id), labels), pos
