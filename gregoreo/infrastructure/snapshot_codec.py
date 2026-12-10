"""A Snapshot as payloads of at most MAX_PAYLOAD_SIZE, and back (docs/adr/0026).

Why explicit layouts, not pickle: pickle ties the bytes to the class layout
(rename a field and an old snapshot means something else, or nothing), runs
code on load, and is useless to the Rust rewrite. Same style as the log's
records: structs, explicit enum codes, u16-length UTF-8 strings.

Why one byte stream cut into payloads, not one payload per section: a check
with 100k series is a section far bigger than a record. The stream is
VERSION|BODY_LENGTH|BODY_CRC32, then the body; it is cut into payloads of exactly
MAX_PAYLOAD_SIZE, the last one shorter. The cut is canonical (the decoder
refuses any other), so a lost, repeated or reordered payload is never
mistaken for a different valid snapshot, BODY_LENGTH says when the tail
is missing, and the CRC32 of the body catches payloads swapped or mixed from
two snapshots (the cut stays canonical when two full-size ones swap, and the
opaque check sections could then read as another valid snapshot). The WAL
orders payloads by LSN too, but the codec checks on its own.
Whatever stores the payloads (one record each, with its own CRC) owns
detecting damage inside one; this owns the whole.

Body: LSN|DELIVERED, CONFIG, CHECKS, LAST_TIMESTAMPS, OPEN_ALERTS, PENDING.
Every collection is a u32 count and its items, written sorted (pending: in
decision order), and the decoder refuses anything unsorted or duplicated, so
decoding is exact: what decodes encodes back to the same payloads.
"""

import math
import struct
import zlib
from collections.abc import Callable, Sequence

from gregoreo.domain import ConfigApplied, Labels, SeriesId
from gregoreo.domain.checks.base import (
    CODE_STATE,
    STATE_CODE,
    CheckRemoved,
    Notification,
    Transition,
)
from gregoreo.domain.open_alerts import OpenAlertsState
from gregoreo.domain.snapshot import Snapshot
from gregoreo.infrastructure.event_log import _decode_str, _encode_str
from gregoreo.infrastructure.wal import MAX_PAYLOAD_SIZE, WalCorrupted

_VERSION = 1
_HEAD = struct.Struct("<BQI")  # VERSION|BODY_LENGTH|BODY_CRC32
_POSITIONS = struct.Struct("<qq")  # LSN|DELIVERED
_COUNT = struct.Struct("<I")
_FLAG = struct.Struct("<B")
_AT = struct.Struct("<q")
_U64 = struct.Struct("<Q")
_I64 = struct.Struct("<q")
_PAIR = struct.Struct("<QQ")  # SERIES_ID|TIMESTAMP
_DECIDED = struct.Struct("<QqB")  # SERIES_ID|LSN|STATE (after the identity, before the labels)
# KIND, then for a transition: SERIES_ID|FROM|TO|LSN|TIMESTAMP|VALUE after
# CHECK and VERSION and before the labels; for a removal just LSN.
_TRANSITION = struct.Struct("<QBBqQd")
_TRANSITION_KIND, _REMOVED_KIND = 0, 1
_NAN_AT = _TRANSITION.size - 8  # where VALUE starts in a _TRANSITION
_CANONICAL_NAN = struct.pack("<d", math.nan)


def encode(snapshot: Snapshot) -> list[bytes]:
    """Payloads of the snapshot; ValueError if it can't be encoded (a number out of range)."""
    try:
        body = _encode_body(snapshot)
    except struct.error as error:
        raise ValueError(f"snapshot can't be encoded: {error}") from None
    stream = _HEAD.pack(_VERSION, len(body), zlib.crc32(body)) + body
    return [stream[i : i + MAX_PAYLOAD_SIZE] for i in range(0, len(stream), MAX_PAYLOAD_SIZE)]


def decode(payloads: Sequence[bytes]) -> Snapshot:
    """The snapshot `encode` wrote; WalCorrupted for anything else."""
    for payload in payloads[:-1]:
        if len(payload) != MAX_PAYLOAD_SIZE:
            raise WalCorrupted("snapshot payload cut where the encoder never cuts")
    if not payloads or not 0 < len(payloads[-1]) <= MAX_PAYLOAD_SIZE:
        raise WalCorrupted("snapshot payloads missing or empty")
    stream = b"".join(payloads)
    if len(stream) < _HEAD.size:
        raise WalCorrupted("truncated snapshot")
    version, length, crc = _HEAD.unpack_from(stream)
    if version != _VERSION:
        raise WalCorrupted(f"unknown snapshot version {version}")
    if len(stream) - _HEAD.size != length:
        raise WalCorrupted("snapshot length does not match its payloads")
    if zlib.crc32(stream[_HEAD.size :]) != crc:
        raise WalCorrupted("snapshot checksum mismatch")
    reader = _Reader(stream, _HEAD.size)
    snapshot = _decode_body(reader)
    if reader.pos != len(stream):
        raise WalCorrupted("trailing bytes in snapshot")
    return snapshot


# --- writing ----------------------------------------------------------------


def _encode_body(s: Snapshot) -> bytes:
    parts = [_POSITIONS.pack(s.lsn, s.delivered), _encode_config(s.config)]
    parts.append(_COUNT.pack(len(s.checks)))
    for identity, state in sorted(s.checks.items()):
        parts += [_encode_str(identity), _COUNT.pack(len(state)), state]
    parts.append(_COUNT.pack(len(s.last_timestamps)))
    for series_id, timestamp in sorted(s.last_timestamps.items()):
        parts.append(_PAIR.pack(series_id, timestamp))
    parts.append(_COUNT.pack(len(s.open_alerts.decided)))
    for identity, series_id, lsn, labels, state in s.open_alerts.decided:
        parts += [
            _encode_str(identity),
            _DECIDED.pack(series_id, lsn, STATE_CODE[state]),
            _encode_labels(labels),
        ]
    parts.append(_COUNT.pack(len(s.open_alerts.closed)))
    for identity, lsn in s.open_alerts.closed:
        parts += [_encode_str(identity), _I64.pack(lsn)]
    parts.append(_COUNT.pack(len(s.pending)))
    parts += (_encode_notification(n) for n in s.pending)
    return b"".join(parts)


def _encode_config(config: ConfigApplied | None) -> bytes:
    if config is None:
        return _FLAG.pack(0)
    return b"".join(
        (
            _FLAG.pack(1),
            _encode_str(config.sha),
            _AT.pack(config.at),
            _COUNT.pack(len(config.identities)),
            *(_encode_str(i) for i in config.identities),
        )
    )


def _encode_labels(labels: Labels) -> bytes:
    # u16 strings and a u32 count, unlike the log's u8 label lengths: a
    # snapshot copies labels of whatever the log accepted, and costs nothing
    # to make roomier.
    return b"".join(
        (
            _COUNT.pack(len(labels.pairs)),
            *(_encode_str(x) for pair in labels.pairs for x in pair),
        )
    )


def _encode_notification(n: Notification) -> bytes:
    match n:
        case Transition():
            # A NaN is written as the one canonical NaN (math.nan's bits),
            # whatever bits it had: see _decode_notification.
            value = math.nan if math.isnan(n.value) else n.value
            return b"".join(
                (
                    _FLAG.pack(_TRANSITION_KIND),
                    _encode_str(n.check),
                    _encode_str(n.version),
                    _TRANSITION.pack(
                        n.series_id,
                        STATE_CODE[n.from_state],
                        STATE_CODE[n.to_state],
                        n.lsn,
                        n.timestamp,
                        value,
                    ),
                    _encode_labels(n.labels),
                )
            )
        case CheckRemoved():
            return b"".join(
                (
                    _FLAG.pack(_REMOVED_KIND),
                    _encode_str(n.check),
                    _encode_str(n.version),
                    _I64.pack(n.lsn),
                )
            )
    raise ValueError(f"not a notification: {n!r}")


# --- reading ----------------------------------------------------------------


class _Reader:
    def __init__(self, data: bytes, pos: int) -> None:
        self.data, self.pos = data, pos

    def unpack(self, layout: struct.Struct) -> tuple:
        if self.pos + layout.size > len(self.data):
            raise WalCorrupted("truncated snapshot")
        values = layout.unpack_from(self.data, self.pos)
        self.pos += layout.size
        return values

    def string(self) -> str:
        value, self.pos = _decode_str(self.data, self.pos)
        return value

    def raw(self, length: int) -> bytes:
        if self.pos + length > len(self.data):
            raise WalCorrupted("truncated snapshot")
        value = self.data[self.pos : self.pos + length]
        self.pos += length
        return value

    def items[T](self, read: Callable[[], T]) -> list[T]:
        # Not preallocated from the count: a corrupt count of 4 billion fails
        # at the first item that isn't there, having allocated nothing.
        (count,) = self.unpack(_COUNT)
        return [read() for _ in range(count)]


def _strictly_ascending(keys: Sequence, what: str) -> None:
    if any(a >= b for a, b in zip(keys, keys[1:], strict=False)):
        raise WalCorrupted(f"snapshot {what} not sorted or not unique")


def _state(code: int):
    try:
        return CODE_STATE[code]
    except KeyError:
        raise WalCorrupted(f"unknown state {code}") from None


def _decode_labels(r: _Reader) -> Labels:
    pairs = r.items(lambda: (r.string(), r.string()))
    try:
        return Labels(tuple(pairs))
    except ValueError:
        raise WalCorrupted("labels not sorted or not unique") from None


def _decode_body(r: _Reader) -> Snapshot:
    lsn, delivered = r.unpack(_POSITIONS)
    config = _decode_config(r)

    checks = r.items(lambda: (r.string(), r.raw(r.unpack(_COUNT)[0])))
    _strictly_ascending([identity for identity, _ in checks], "checks")

    timestamps = r.items(lambda: r.unpack(_PAIR))
    _strictly_ascending([series_id for series_id, _ in timestamps], "timestamps")

    def decided():
        identity = r.string()
        series_id, at, code = r.unpack(_DECIDED)
        return identity, SeriesId(series_id), at, _decode_labels(r), _state(code)

    decided_entries = r.items(decided)
    _strictly_ascending([(i, s) for i, s, *_ in decided_entries], "open alerts")
    closed = r.items(lambda: (r.string(), r.unpack(_I64)[0]))
    _strictly_ascending([identity for identity, _ in closed], "closings")

    pending = r.items(lambda: _decode_notification(r))
    return Snapshot(
        lsn,
        dict(checks),
        tuple(pending),
        delivered,
        OpenAlertsState(tuple(decided_entries), tuple(closed)),
        {SeriesId(series_id): timestamp for series_id, timestamp in timestamps},
        config,
    )


def _decode_config(r: _Reader) -> ConfigApplied | None:
    (present,) = r.unpack(_FLAG)
    if present == 0:
        return None
    if present != 1:
        raise WalCorrupted("bad config flag in snapshot")
    sha = r.string()
    (at,) = r.unpack(_AT)
    identities = r.items(r.string)
    try:
        return ConfigApplied(sha, tuple(identities), at)
    except ValueError:
        raise WalCorrupted("config identities not sorted or not unique") from None


def _decode_notification(r: _Reader) -> Notification:
    (kind,) = r.unpack(_FLAG)
    check, version = r.string(), r.string()
    if kind == _REMOVED_KIND:
        return CheckRemoved(check, version, r.unpack(_I64)[0])
    if kind != _TRANSITION_KIND:
        raise WalCorrupted(f"unknown notification kind {kind}")
    start = r.pos
    series_id, from_code, to_code, lsn, timestamp, value = r.unpack(_TRANSITION)
    if math.isnan(value):
        # A config's announcement carries NaN (no sample decided it, the
        # config did: store._by_config), so a pending one is in snapshots.
        # Only the canonical NaN is accepted, so decoding stays exact: one
        # encoding per snapshot. (Task 5 refused NaN outright, before
        # announcements could be pending in one.) Such a Transition never
        # compares equal to another, NaN != NaN, so whoever compares them
        # (tests) must look at the value on its own.
        if r.data[start + _NAN_AT : start + _TRANSITION.size] != _CANONICAL_NAN:
            raise WalCorrupted("non-canonical NaN in a pending transition")
        value = math.nan
    return Transition(
        check,
        version,
        SeriesId(series_id),
        _decode_labels(r),
        _state(from_code),
        _state(to_code),
        lsn,
        timestamp,
        value,
    )
