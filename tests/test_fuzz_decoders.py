"""Decoders against arbitrary and damaged bytes (docs/adr/0024).

Whatever is on disk, a decoder either refuses it with WalCorrupted or
returns records that are really there. Any other exception would stop a
restart with a confusing error; a wrong record would be worse.
"""

import struct

from hypothesis import given, settings
from hypothesis import strategies as st

from gregoreo.domain import ConfigApplied, Delivered, SampleAppended, SeriesDefined
from gregoreo.infrastructure.event_log import (
    _DELIVERED,
    RecordType,
    WalEventLog,
    _encode_delivery,
    decode_record,
    encode_config,
)
from gregoreo.infrastructure.tenant_log import decode_catalog, encode_catalog
from gregoreo.infrastructure.wal import HEADER_SIZE, WalCorrupted, WriteAheadLog

_LSN = 4096
_RECORD_TYPES = st.sampled_from(list(RecordType)) | st.integers(0, 255)


def _encode(events) -> bytes:
    """Encode decoded events back into the payload they must have come from."""
    if len(events) == 1 and isinstance(events[0], Delivered):
        d = events[0]
        return _DELIVERED.pack(d.up_to, len(d.deliveries)) + b"".join(
            _encode_delivery(x) for x in d.deliveries
        )
    if len(events) == 1 and isinstance(events[0], ConfigApplied):
        return encode_config(events[0])
    assert all(isinstance(e, SampleAppended | SeriesDefined) for e in events)
    return WalEventLog.encode(events).data


def _decodes_exactly_or_refuses(payload: bytes, rtype: int) -> None:
    try:
        recorded = list(decode_record(_LSN, rtype, payload))
    except WalCorrupted:
        return
    # Decoding is exact: what came out encodes back to the same bytes, and
    # every event's LSN points inside the record it came from.
    assert _encode([r.event for r in recorded]) == payload
    assert all(_LSN <= r.lsn < _LSN + HEADER_SIZE + max(len(payload), 1) for r in recorded)


@given(st.binary(max_size=512), _RECORD_TYPES)
def test_any_payload_decodes_or_is_corruption(payload, rtype):
    _decodes_exactly_or_refuses(payload, rtype)


_U64 = st.integers(0, 2**64 - 1)


@st.composite
def _structured_payload(draw):
    """Bytes shaped like an EVENTS payload, so fuzzing goes past the first byte."""
    parts = []
    for _ in range(draw(st.integers(1, 4))):
        if draw(st.booleans()):
            series_id, timestamp, value = draw(_U64), draw(_U64), draw(st.floats())
            parts.append(b"\x00" + struct.pack("<QQd", series_id, timestamp, value))
        else:
            # Labels drawn as raw bytes: not always UTF-8, sorted or unique,
            # and the count may not match the pairs that follow.
            names = draw(st.lists(st.binary(max_size=8), max_size=3))
            body = b"".join(bytes([len(n)]) + n for n in names for _ in range(2))
            head = struct.pack("<QB", draw(_U64), draw(st.integers(0, 4)))
            parts.append(b"\x01" + head + body)
    data = b"".join(parts)
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_structured_payload())
def test_events_shaped_payload_decodes_or_is_corruption(payload):
    _decodes_exactly_or_refuses(payload, RecordType.EVENTS)


# No deadline: every append is synced (F_FULLFSYNC on macOS), and a slow CI
# disk can take longer than Hypothesis' 200 ms per example without any bug.
@settings(deadline=None)
@given(
    st.lists(st.binary(max_size=64), min_size=1, max_size=20),
    st.data(),
)
def test_damaged_wal_recovers_a_prefix_or_refuses(tmp_path_factory, records, data):
    path = tmp_path_factory.mktemp("wal") / "log"
    wal = WriteAheadLog(path)
    list(wal.recover())
    written = [(wal.append(i % 256, p), i % 256, p) for i, p in enumerate(records)]
    wal.close()

    raw = bytearray(path.read_bytes())
    if data.draw(st.booleans(), label="truncate"):
        raw = raw[: data.draw(st.integers(0, len(raw) - 1), label="cut at")]
    else:
        at = data.draw(st.integers(0, len(raw) - 1), label="flip at")
        raw[at] ^= data.draw(st.integers(1, 255), label="xor")
    path.write_bytes(bytes(raw))

    wal = WriteAheadLog(path)
    try:
        recovered = list(wal.recover())
    except WalCorrupted:
        return
    finally:
        wal.close()
    assert recovered == written[: len(recovered)]


@st.composite
def _delivered_payload(draw):
    """Bytes shaped like a DELIVERED payload, so fuzzing reaches the kind byte.

    Each delivery: CHECK, VERSION, KIND|SERIES_ID|LSN|STATE|AT, then four
    strings; kind, series and state drawn around the valid ones (a
    check-removed delivery must have series 0 and state OK).
    """

    def string() -> bytes:
        raw = draw(st.binary(max_size=4))
        return struct.pack("<H", len(raw)) + raw

    deliveries = []
    for _ in range(draw(st.integers(0, 3))):
        fixed = struct.pack(
            "<BQqBq",
            draw(st.integers(0, 2) | st.integers(0, 255)),
            draw(st.integers(0, 2) | _U64),
            draw(st.integers(-1, 2**63 - 1)),
            draw(st.integers(0, 3)),
            draw(st.integers(-(2**63), 2**63 - 1)),
        )
        deliveries.append(string() + string() + fixed + b"".join(string() for _ in range(4)))
    count = draw(st.integers(0, 4) | st.just(len(deliveries)))
    data = struct.pack("<qI", draw(st.integers(-1, 2**63 - 1)), count) + b"".join(deliveries)
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_delivered_payload())
def test_delivered_shaped_payload_decodes_exactly_or_is_corruption(payload):
    _decodes_exactly_or_refuses(payload, RecordType.DELIVERED)


@st.composite
def _config_payload(draw):
    """Bytes shaped like a CONFIG_APPLIED payload: SHA, AT|COUNT, identities.

    Strings as raw bytes (not always UTF-8), identities not always sorted
    or unique, the count not always matching, and sometimes cut short.
    """

    def string() -> bytes:
        raw = draw(st.binary(max_size=6) | st.sampled_from([b"a@1", b"b@1", b"c@2"]))
        return struct.pack("<H", len(raw)) + raw

    identities = [string() for _ in range(draw(st.integers(0, 4)))]
    count = draw(st.integers(0, 5) | st.just(len(identities)))
    at = draw(st.integers(-(2**63), 2**63 - 1))
    data = string() + struct.pack("<qI", at, count) + b"".join(identities)
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_config_payload())
def test_config_shaped_payload_decodes_exactly_or_is_corruption(payload):
    _decodes_exactly_or_refuses(payload, RecordType.CONFIG_APPLIED)


@st.composite
def _catalog_payload(draw):
    """Bytes shaped like catalog entries: an LSN, then something like a definition."""
    parts = []
    for _ in range(draw(st.integers(1, 3))):
        names = draw(st.lists(st.binary(max_size=8), max_size=3))
        body = b"".join(bytes([len(n)]) + n for n in names for _ in range(2))
        head = struct.pack("<QQB", draw(_U64), draw(_U64), draw(st.integers(0, 4)))
        parts.append(head + body)
    data = b"".join(parts)
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(st.binary(max_size=512) | _catalog_payload(), _RECORD_TYPES)
def test_any_catalog_record_decodes_exactly_or_is_corruption(payload, rtype):
    try:
        entries = decode_catalog(rtype, payload)
    except WalCorrupted:
        return
    assert rtype == RecordType.DEFINITIONS
    assert encode_catalog(entries) == payload
