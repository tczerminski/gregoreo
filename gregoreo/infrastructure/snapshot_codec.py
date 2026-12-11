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

Body: LSN|DELIVERED, CONFIG, CHECKS, LAST_TIMESTAMPS, OPEN_ALERTS, PENDING,
HA_CONFIG, HA_LEADERS, PROBLEMS. Every collection is a u32 count and its
items, written sorted (pending: in decision order), and the decoder refuses
anything unsorted or duplicated, so decoding is exact: what decodes encodes
back to the same payloads.
"""

import math
import struct
import zlib
from collections.abc import Callable, Sequence

from gregoreo.domain import (
    CheckQuarantined,
    ConfigApplied,
    DeliveryFailing,
    Labels,
    Recorded,
    SeriesId,
)
from gregoreo.domain.checks.base import (
    CAUSE_CODE,
    CODE_CAUSE,
    CODE_STATE,
    STATE_CODE,
    AlertTransition,
    CheckRemoved,
    CheckState,
    Notification,
)
from gregoreo.domain.open_alerts import OpenAlertsState
from gregoreo.domain.snapshot import Snapshot
from gregoreo.infrastructure.event_log import (
    RecordType,
    _decode_str,
    _encode_str,
    decode_delivery_failing,
    decode_ha_config,
    decode_labels,
    decode_quarantine_at,
    encode_check_quarantined,
    encode_delivery_failing,
    encode_ha_config,
    encode_labels,
)
from gregoreo.infrastructure.wal import MAX_PAYLOAD_SIZE, WalCorrupted

# 2 since the HA section (docs/adr/0034), 3 since the problems section
# (problems as facts). Bumped, not appended to: an older snapshot is refused
# by its number, plainly, rather than as a body that stops short of a
# section. No reader of an older version is kept (no legacy formats, the
# user's rule); nothing is deployed, so no log with one is meant to exist.
_VERSION = 3
_HEAD = struct.Struct("<BQI")  # VERSION|BODY_LENGTH|BODY_CRC32
_POSITIONS = struct.Struct("<qq")  # LSN|DELIVERED
_COUNT = struct.Struct("<I")
_FLAG = struct.Struct("<B")
_AT = struct.Struct("<q")
_U64 = struct.Struct("<Q")
_I64 = struct.Struct("<q")
_PAIR = struct.Struct("<QQ")  # SERIES_ID|TIMESTAMP
# HA_CONFIG: event_log.encode_ha_config's bytes, as in an HA_CONFIG_APPLIED
# record (one format). HA_LEADERS: COUNT, then per cluster, ascending by
# name: CLUSTER, LEADER (strings) and LAST_SEEN, a sample timestamp (u64).
_LAST_SEEN = struct.Struct("<Q")
_DECIDED = struct.Struct("<qB")  # LSN|STATE (after the identity and the group)
# KIND, CHECK, VERSION, then for an alert's decision: GROUP (labels), then
# FROM|TO|CAUSE|LSN|TIMESTAMP|SERIES_ID|HAS_VALUE|VALUE, then the series'
# LABELS; for a removal just LSN. CAUSE is CAUSE_CODE's (checks/base.py).
# Decisions of CONFIG (an announcement) and SERIES_DROPPED (a closing by a
# drop, docs/adr/0030) carry no value: HAS_VALUE 0 and VALUE 0.0, one
# encoding, as ThresholdState's optional fields are.
_ALERT = struct.Struct("<BBBqQQBd")
# PROBLEMS: COUNT, then per open problem, ascending by LSN: LSN u64 (of the
# fact that opened it) | RTYPE u8 | LENGTH u32, then the fact's payload as
# its record holds it. RTYPE is the record's type (CHECK_QUARANTINED or
# DELIVERY_FAILING): one vocabulary and one layout for a fact, in a record
# or a snapshot. Options were a layout of the problem's own (a second
# encoding of the same fact, to keep in step with the first) or this.
_PROBLEM = struct.Struct("<QBI")
_ALERT_KIND, _REMOVED_KIND = 0, 1
_ZERO = struct.pack("<d", 0.0)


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
    for identity, group, lsn, state in s.open_alerts.decided:
        parts += [
            _encode_str(identity),
            encode_labels(group),
            _DECIDED.pack(lsn, STATE_CODE[state]),
        ]
    parts.append(_COUNT.pack(len(s.open_alerts.closed)))
    for identity, lsn in s.open_alerts.closed:
        parts += [_encode_str(identity), _I64.pack(lsn)]
    parts.append(_COUNT.pack(len(s.pending)))
    parts += (_encode_notification(n) for n in s.pending)
    parts += [encode_ha_config(s.ha_config), _COUNT.pack(len(s.ha_leaders))]
    for cluster, (leader, last_seen) in sorted(s.ha_leaders.items()):
        parts += [_encode_str(cluster), _encode_str(leader), _LAST_SEEN.pack(last_seen)]
    parts.append(_COUNT.pack(len(s.problems)))
    for entry in sorted(s.problems, key=lambda entry: entry.lsn):
        rtype, payload = _encode_problem(entry.event)
        parts += [_PROBLEM.pack(entry.lsn, rtype, len(payload)), payload]
    return b"".join(parts)


def _encode_problem(event: CheckQuarantined | DeliveryFailing) -> tuple[int, bytes]:
    match event:
        case CheckQuarantined():
            return RecordType.CHECK_QUARANTINED, encode_check_quarantined(event)
        case DeliveryFailing():
            return RecordType.DELIVERY_FAILING, encode_delivery_failing(event)
    raise ValueError(f"not a fact that opens a problem: {event!r}")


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


def _encode_notification(n: Notification) -> bytes:
    match n:
        case AlertTransition():
            return b"".join(
                (
                    _FLAG.pack(_ALERT_KIND),
                    _encode_str(n.check),
                    _encode_str(n.version),
                    encode_labels(n.group),
                    _ALERT.pack(
                        STATE_CODE[n.from_state],
                        STATE_CODE[n.to_state],
                        CAUSE_CODE[n.cause],
                        n.lsn,
                        n.timestamp,
                        n.series_id,
                        n.value is not None,
                        0.0 if n.value is None else n.value,
                    ),
                    encode_labels(n.labels),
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

    def labels(self) -> Labels:
        value, self.pos = decode_labels(self.data, self.pos)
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


def _cause(code: int):
    try:
        return CODE_CAUSE[code]
    except KeyError:
        raise WalCorrupted(f"unknown cause {code}") from None


def _decode_body(r: _Reader) -> Snapshot:
    lsn, delivered = r.unpack(_POSITIONS)
    config = _decode_config(r)

    checks = r.items(lambda: (r.string(), r.raw(r.unpack(_COUNT)[0])))
    _strictly_ascending([identity for identity, _ in checks], "checks")

    timestamps = r.items(lambda: r.unpack(_PAIR))
    _strictly_ascending([series_id for series_id, _ in timestamps], "timestamps")

    def decided():
        identity, group = r.string(), r.labels()
        at, code = r.unpack(_DECIDED)
        state = _state(code)
        if state is CheckState.PENDING:
            raise WalCorrupted("a pending alert in a snapshot")  # alerts are OK or FIRING
        return identity, group, at, state

    decided_entries = r.items(decided)
    _strictly_ascending([(i, g.pairs) for i, g, *_ in decided_entries], "open alerts")
    closed = r.items(lambda: (r.string(), r.unpack(_I64)[0]))
    _strictly_ascending([identity for identity, _ in closed], "closings")

    pending = r.items(lambda: _decode_notification(r))

    ha_config, r.pos = decode_ha_config(r.data, r.pos)
    leaders = r.items(lambda: (r.string(), (r.string(), r.unpack(_LAST_SEEN)[0])))
    _strictly_ascending([cluster for cluster, _ in leaders], "HA leaders")
    problems = r.items(lambda: _decode_problem(r))
    _strictly_ascending([entry.lsn for entry in problems], "problems")
    if any(entry.lsn >= lsn for entry in problems):
        raise WalCorrupted("a problem opened after its snapshot")
    # Per kind and subject as the projection holds them: one, or of a
    # quarantine two, the second failing earlier than the first (Problems
    # keeps the opening fact and the one that failed earliest). Anything
    # else would not restore to itself, so decoding would not be exact.
    firsts: dict[str | None, Recorded] = {}
    seconds: set[str | None] = set()
    for entry in problems:
        key = entry.event.identity if isinstance(entry.event, CheckQuarantined) else None
        first = firsts.setdefault(key, entry)
        if first is entry:
            continue
        if key is None or key in seconds or entry.event.failed_lsn >= first.event.failed_lsn:
            raise WalCorrupted("two open problems of one kind and subject in a snapshot")
        seconds.add(key)
    return Snapshot(
        lsn,
        dict(checks),
        tuple(pending),
        delivered,
        OpenAlertsState(tuple(decided_entries), tuple(closed)),
        {SeriesId(series_id): timestamp for series_id, timestamp in timestamps},
        config,
        ha_config,
        dict(leaders),
        tuple(problems),
    )


def _decode_problem(r: _Reader) -> Recorded[CheckQuarantined] | Recorded[DeliveryFailing]:
    lsn, rtype, length = r.unpack(_PROBLEM)
    payload = r.raw(length)
    match rtype:
        case RecordType.CHECK_QUARANTINED:
            return Recorded(lsn, decode_quarantine_at(lsn, payload))
        case RecordType.DELIVERY_FAILING:
            return Recorded(lsn, decode_delivery_failing(payload))
    raise WalCorrupted(f"unknown problem record type {rtype} in a snapshot")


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
    if kind != _ALERT_KIND:
        raise WalCorrupted(f"unknown notification kind {kind}")
    group = r.labels()
    from_code, to_code, cause_code, lsn, timestamp, series_id, has_value, value = r.unpack(_ALERT)
    # One encoding per decision, so decoding stays exact: a flag is 0 or 1,
    # no value is 0.0, and a value is never NaN (a NaN sample is no sample,
    # it decides nothing: SeriesCheck.apply).
    if has_value > 1:
        raise WalCorrupted("bad value flag in a pending alert")
    if not has_value and r.data[r.pos - len(_ZERO) : r.pos] != _ZERO:  # VALUE ends _ALERT
        raise WalCorrupted("a value where a pending alert has none")
    if has_value and math.isnan(value):
        raise WalCorrupted("NaN value in a pending alert")
    labels = r.labels()
    try:
        return AlertTransition(
            check,
            version,
            group,
            _state(from_code),
            _state(to_code),
            lsn,
            timestamp,
            SeriesId(series_id),
            labels,
            value if has_value else None,
            _cause(cause_code),
        )
    except ValueError:
        raise WalCorrupted("a pending alert that is not as we write them") from None
