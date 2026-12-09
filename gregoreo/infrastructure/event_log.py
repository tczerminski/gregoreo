import struct
from collections.abc import Iterator
from enum import IntEnum

from gregoreo.application.delivery import Delivered
from gregoreo.application.store import LogEvent
from gregoreo.domain import (
    Labels,
    Recorded,
    Sample,
    SampleAppended,
    SeriesDefined,
    SeriesId,
)
from gregoreo.infrastructure.wal import WalCorrupted, WriteAheadLog


class RecordType(IntEnum):
    SAMPLE = 0
    DEFINITION = 1
    DELIVERED = 2


# SERIES_ID|TIMESTAMP|VALUE
_SAMPLE = struct.Struct("<QQd")
# SERIES_ID|LABELS_COUNT, then LABELS_COUNT x (NAME_LEN|NAME|VALUE_LEN|VALUE)
_DEFINITION = struct.Struct("<QB")
_U8 = struct.Struct("<B")
# UP_TO (signed: -1 means nothing yet)
_DELIVERED = struct.Struct("<q")


class WalEventLog:
    """Persists the store's events (domain events and Delivered) as WAL records."""

    def __init__(self, wal: WriteAheadLog) -> None:
        self._wal = wal

    def append(self, event: LogEvent) -> int:
        rtype, payload = _encode(event)
        return self._wal.append(rtype, payload)

    def recover(self) -> Iterator[Recorded[LogEvent]]:
        for lsn, rtype, payload in self._wal.recover():
            yield Recorded(lsn, _decode(rtype, payload))

    def read(self, start: int = 0) -> Iterator[Recorded[LogEvent]]:
        for lsn, rtype, payload in self._wal.read(start):
            yield Recorded(lsn, _decode(rtype, payload))

    def close(self) -> None:
        self._wal.close()


def _encode(event: LogEvent) -> tuple[RecordType, bytes]:
    match event:
        case Delivered(up_to):
            return RecordType.DELIVERED, _DELIVERED.pack(up_to)
        case SampleAppended(series_id, Sample(timestamp, value)):
            return RecordType.SAMPLE, _SAMPLE.pack(series_id, timestamp, value)
        case SeriesDefined(series_id, labels):
            return RecordType.DEFINITION, _encode_definition(series_id, labels)
    raise TypeError(f"unsupported event {event!r}")


def _decode(rtype: int, payload: bytes) -> LogEvent:
    match rtype:
        case RecordType.DELIVERED:
            if len(payload) != _DELIVERED.size:
                raise WalCorrupted("bad delivered record")
            (up_to,) = _DELIVERED.unpack(payload)
            return Delivered(up_to)
        case RecordType.SAMPLE:
            series_id, timestamp, value = _SAMPLE.unpack(payload)
            return SampleAppended(SeriesId(series_id), Sample(timestamp, value))
        case RecordType.DEFINITION:
            return _decode_definition(payload)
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


def _decode_definition(payload: bytes) -> SeriesDefined:
    series_id, count = _DEFINITION.unpack_from(payload, 0)
    pos = _DEFINITION.size
    pairs = []
    for _ in range(count):
        pair = []
        for _ in range(2):
            (n,) = _U8.unpack_from(payload, pos)
            pos += _U8.size
            raw = payload[pos : pos + n]
            if len(raw) != n:
                raise WalCorrupted("truncated definition")
            pair.append(raw.decode("utf-8"))
            pos += n
        pairs.append((pair[0], pair[1]))
    if pos != len(payload):
        raise WalCorrupted("trailing bytes in definition")
    return SeriesDefined(SeriesId(series_id), Labels(tuple(pairs)))
