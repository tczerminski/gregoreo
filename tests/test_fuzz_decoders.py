"""Decoders against arbitrary and damaged bytes (docs/adr/0024).

Whatever is on disk, a decoder either refuses it with WALCorrupted or
returns records that are really there. Any other exception would stop a
restart with a confusing error; a wrong record would be worse.
"""

import contextlib
import dataclasses
import functools
import hashlib
import itertools
import json
import math
import random
import re
import socket
import struct
import urllib.parse
import zlib
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from compression import zstd
from email.message import Message
from typing import Any, NamedTuple, Protocol, override

import pytest
import zstandard
from hypothesis import assume, event, example, given, settings
from hypothesis import strategies as st

from gregoreo.facts.domain import (
    CheckQuarantined,
    Delivered,
    Delivery,
    DeliveryFailed,
    DeliveryRestored,
    DomainEvent,
    DropReason,
    ErrorValue,
    Labels,
    QuarantineCause,
    Receipt,
    Recorded,
    RetentionForced,
    Sample,
    SampleAppended,
    ScrapersConfigApplied,
    ScrapingLeaderChanged,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
    bundle,
    port,
)
from gregoreo.facts.domain.audit import (
    AuditEntry,
    CheckQuarantinedEntry,
    CheckRemovedEntry,
    DecidingSample,
    DeliveredEntry,
    DeliveryFailedEntry,
    DeliveryRestoredEntry,
    DropCause,
    OperatorDropEntry,
    PhaseEntry,
    RetentionEntry,
    ScrapersConfigEntry,
    ScrapingLeaderEntry,
    SegmentCompactedEntry,
    TransitionEntry,
    TTLDropEntry,
)
from gregoreo.facts.domain.checks import (
    Alert,
    AlertChanged,
    AlertTransition,
    Cause,
    Check,
    CheckClosing,
    Duration,
    MalformedState,
    Notification,
    Samples,
    SeriesPhaseChanged,
    SeriesState,
)
from gregoreo.facts.domain.checks.definition import CheckDefined, CheckRemoved
from gregoreo.facts.domain.delivery import NotificationName, ReportedDelivery, ReportedFailure
from gregoreo.facts.domain.events import MAX_ERROR_MESSAGE, MAX_ERROR_TYPE
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.owed import Owed
from gregoreo.facts.domain.problems import Problem
from gregoreo.facts.domain.scraping import ScrapersConfig
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.domain.status_json import series_text
from gregoreo.facts.infrastructure import compacted, port_codec, snapshot_codec
from gregoreo.facts.infrastructure.audit_codec import (
    AuditKind,
    decode_audit_header,
    decode_audit_record,
    decode_body,
    decode_write,
    encode_audit_header,
    encode_audit_record,
    encode_body,
    encode_write,
    kind_of,
    write_records,
)
from gregoreo.facts.infrastructure.catalog import (
    CatalogHeader,
    decode_catalog,
    decode_catalog_drops,
    decode_catalog_end,
    decode_catalog_header,
    encode_catalog,
    encode_catalog_drops,
    encode_catalog_end,
    encode_catalog_header,
)
from gregoreo.facts.infrastructure.column_codec import (
    decode_block,
    decode_timestamps,
    decode_values,
    encode_block,
    encode_timestamps,
    encode_values,
    varint,
)
from gregoreo.facts.infrastructure.compacted import (
    build,
    build_from_path,
    expand,
    is_complete,
    read_block,
    read_index,
    read_tail,
    select,
    skim,
)
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    SegmentHeader,
    decode_delivered,
    decode_record,
    decode_segment_header,
    encode_check_quarantined,
    encode_delivered,
    encode_delivery_failed,
    encode_delivery_restored,
    encode_events,
    encode_retention_forced,
    encode_scrapers_config_applied,
    encode_segment_compacted,
    encode_segment_header,
    encode_series_dropped,
)
from gregoreo.facts.infrastructure.medium import MemoryMedium
from gregoreo.facts.infrastructure.segments import FRAMING, SegmentReader
from gregoreo.facts.infrastructure.wal import (
    HEADER_SIZE,
    MAX_PAYLOAD_SIZE,
    WALCorrupted,
    WriteAheadLog,
    encode_record,
    parse_records,
)
from gregoreo.gateway.adapters.http import http_gateway, snappy, text_format
from gregoreo.gateway.adapters.http import remote_write as codec
from gregoreo.gateway.adapters.http.remote_write import TimeSeries
from gregoreo.gateway.domain.packing import ReportedSample
from gregoreo.ingest.application.store import TimeSeriesStore
from gregoreo.ingest.domain.label_rules import normalize_labels
from gregoreo.query.adapters.cli.explain_cli import parse_group
from gregoreo.query.adapters.http.query_http import Stream, respond
from gregoreo.query.application.live_shard import LiveShard, event_id, parse_event_id
from gregoreo.query.domain.episodes import group_key
from tests import bundle_bytes, definitions_section, gateway_serving, port_bundles
from tests import port_deliveries as reports
from tests.check_facts import NEW, NEW_IDENTITY, UP, UP_07_IDENTITY, UP_IDENTITY
from tests.delivered_bytes import delivery_bytes, payload_of, text
from tests.drawn_definitions import FAULTS, SOUND, hostile_definitions, written
from tests.explain_store import WALL, A, Receipts, hot
from tests.gateway_peers import Served
from tests.hypothesis_profiles import examples
from tests.port_client import socket_directory
from tests.port_serving import port_store
from tests.readers import open_live_shard
from tests.rw_reference import encode_write_request
from tests.stores import events_from, holds, log_of, open_disk_store
from tests.test_compacted import (
    DECIDED_STEPS,
    LOG,
    assemble,
    closed_segment,
    decided_in,
    defined,
    expanded_answer,
    on_medium,
    reseal,
    sample_events,
    seal,
    sections,
    stream_items,
    stream_records,
)
from tests.test_port_codec import bits, framed, read
from tests.test_port_reference import agreed
from tests.test_query_http import serving

_LSN = 4096
_RECORD_TYPES = st.sampled_from(list(RecordType)) | st.integers(0, 255)


def _encode(events: Sequence[DomainEvent]) -> bytes:
    """Encode decoded events back into the payload they must have come from."""
    if len(events) == 1 and isinstance(events[0], Delivered):
        return encode_delivered(events[0])
    if len(events) == 1 and isinstance(events[0], RetentionForced):
        return encode_retention_forced(events[0])
    if len(events) == 1 and isinstance(events[0], SegmentCompacted):
        return encode_segment_compacted(events[0])
    if len(events) == 1 and isinstance(events[0], SeriesDropped):
        [payload] = encode_series_dropped(events[0])  # decoded from one payload: one back
        return payload
    if len(events) == 1 and isinstance(events[0], ScrapersConfigApplied):
        return encode_scrapers_config_applied(events[0])
    if len(events) == 1 and isinstance(events[0], CheckQuarantined):
        return encode_check_quarantined(events[0])
    if len(events) == 1 and isinstance(events[0], DeliveryFailed):
        return encode_delivery_failed(events[0])
    if len(events) == 1 and isinstance(events[0], DeliveryRestored):
        return encode_delivery_restored(events[0])
    entries = (
        SampleAppended | SeriesDefined | ScrapingLeaderChanged | SeriesPhaseChanged | AlertChanged
    )
    assert all(isinstance(e, entries) for e in events)
    return encode_events(events).data


def _bundle_as_told(lsn: int, payload: bytes, found: list[Recorded[Any]]) -> None:
    """A BUNDLE record's facts are what the judge reads in it, and encode back to it."""
    from gregoreo.facts.infrastructure.bundle_codec import encode_bundle

    told = bundle_bytes.told_by(lsn, payload)
    assert told is not None
    at, facts = told
    assert found == [
        Recorded(
            fact.lsn,
            CheckDefined.of(fact.content, at)
            if isinstance(fact.content, bytes)
            else CheckRemoved(*fact.content, at),
            context=fact.cited,
        )
        for fact in facts
    ]
    assert encode_bundle(lsn, at, [(entry.event, entry.context) for entry in found]) == payload


def _decodes_exactly_or_refuses(payload: bytes, rtype: int) -> None:
    try:
        recorded = list(decode_record(_LSN, rtype, payload))
    except WALCorrupted:
        return
    # Decoding is exact: what came out encodes back to the same bytes, and
    # every event's LSN points inside the record it came from.
    if rtype == bundle_bytes.BUNDLE:  # with the causes, which are no part of the events
        _bundle_as_told(_LSN, payload, recorded)
    else:
        assert _encode([r.event for r in recorded]) == payload
    assert all(_LSN <= r.lsn < _LSN + HEADER_SIZE + max(len(payload), 1) for r in recorded)


@given(st.binary(max_size=512), _RECORD_TYPES)
def test_any_payload_decodes_or_is_corruption(payload: bytes, rtype: int) -> None:
    _decodes_exactly_or_refuses(payload, rtype)


_U64 = st.integers(0, 2**64 - 1)


@st.composite
def _structured_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like an EVENTS payload, so fuzzing goes past the first byte."""
    parts = []
    for _ in range(draw(st.integers(1, 4))):
        kind = draw(st.integers(0, 2))
        if kind == 0:
            series_id, timestamp, value = draw(_U64), draw(_U64), draw(st.floats())
            parts.append(b"\x00" + struct.pack("<QQd", series_id, timestamp, value))
        elif kind == 2:
            # A leader change: AT|HAS_PREVIOUS, then CLUSTER, LEADER and
            # maybe PREVIOUS. A flag past 1, strings as raw bytes (not always
            # UTF-8), and a previous leader that may equal the new one.
            names = [draw(st.binary(max_size=3) | st.just(b"a")) for _ in range(3)]
            head = struct.pack("<QB", draw(_U64), draw(st.integers(0, 2)))
            parts.append(b"\x02" + head + b"".join(struct.pack("<H", len(n)) + n for n in names))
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
def test_events_shaped_payload_decodes_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.EVENTS)


# No deadline: every append is synced, and a slow CI disk can take longer
# than Hypothesis' 200 ms per example without any bug.
@settings(deadline=None)
@given(
    st.lists(st.binary(max_size=64), min_size=1, max_size=20),
    st.data(),
)
def test_damaged_wal_recovers_a_prefix_or_refuses(
    tmp_path_factory: pytest.TempPathFactory, records: list[bytes], data: st.DataObject
) -> None:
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
    except WALCorrupted:
        return
    finally:
        wal.close()
    assert recovered == written[: len(recovered)]


# --- a closed segment read by path (the compaction child's parse_records) ------------
#
# The child reads a closed `.seg` whole and parses it strictly, without
# WriteAheadLog (whose recover() cuts and syncs: a reader must not). The
# decoder is `parse_records`, its encoder `encode_record` (what append writes).


@given(st.binary(max_size=256), st.integers(0, 2**40))
def test_any_bytes_parse_as_whole_records_or_are_corruption(data: bytes, base: int) -> None:
    try:
        records = parse_records(data, base)
    except WALCorrupted:
        return
    assert b"".join(encode_record(*record) for record in records) == data
    assert [lsn for lsn, _, _ in records][:1] in ([], [base])


def _image(base: int, records: list[tuple[int, bytes]]) -> tuple[bytes, list[Any]]:
    image, written, lsn = b"", [], base
    for rtype, payload in records:
        written.append((lsn, rtype, payload))
        image += encode_record(lsn, rtype, payload)
        lsn = base + len(image)
    return image, written


_RECORDS = st.lists(st.tuples(st.integers(0, 255), st.binary(max_size=64)), max_size=12)


@given(_RECORDS, st.integers(0, 2**40))
def test_a_record_file_parses_back_to_its_records(
    records: list[tuple[int, bytes]], base: int
) -> None:
    image, written = _image(base, records)
    assert parse_records(image, base) == written


@settings(deadline=None)
@given(_RECORDS, st.integers(0, 2**40))
def test_encode_record_writes_what_the_wal_appends(
    tmp_path_factory: pytest.TempPathFactory, records: list[tuple[int, bytes]], base: int
) -> None:
    # A differential test: the child parses what WriteAheadLog wrote, so the
    # two encodings must be one (append calls encode_record; this pins it).
    path = tmp_path_factory.mktemp("wal") / "log"
    wal = WriteAheadLog(path, base)
    list(wal.recover())
    for rtype, payload in records:
        wal.append(rtype, payload)
    wal.close()
    assert path.read_bytes() == _image(base, records)[0]


@given(_RECORDS.filter(bool), st.integers(0, 2**40), st.data())
def test_a_damaged_record_file_parses_a_prefix_or_is_corruption(
    records: list[tuple[int, bytes]], base: int, data: st.DataObject
) -> None:
    # Strict: a torn tail is corruption here, not a crash to cut. What
    # parses is a prefix of what was written (cut at a record's end), never
    # a record that wasn't.
    image, written = _image(base, records)
    raw = bytearray(image)
    if data.draw(st.booleans(), label="truncate"):
        raw = raw[: data.draw(st.integers(0, len(raw) - 1), label="cut at")]
    else:
        at = data.draw(st.integers(0, len(raw) - 1), label="flip at")
        raw[at] ^= data.draw(st.integers(1, 255), label="xor")
    try:
        parsed = parse_records(bytes(raw), base)
    except WALCorrupted:
        return
    assert parsed == written[: len(parsed)]
    assert len(parsed) < len(written)


@settings(deadline=None)
@given(_RECORDS, st.integers(0, 2**40), st.data())
def test_parse_records_accepts_exactly_what_recovery_accepts_whole(
    tmp_path_factory: pytest.TempPathFactory,
    records: list[tuple[int, bytes]],
    base: int,
    data: st.DataObject,
) -> None:
    # A differential test of the two parsers of one format: the child's
    # (parse_records, over bytes) and recovery's (WriteAheadLog, over the
    # file). parse_records succeeds exactly when recovery reads the whole
    # image with nothing to cut, strict or not, and both give the same
    # records. Images damaged or not, so both sides of "exactly" are drawn.
    image, _ = _image(base, records)
    raw = bytearray(image)
    if raw and data.draw(st.booleans(), label="damage"):
        if data.draw(st.booleans(), label="truncate"):
            raw = raw[: data.draw(st.integers(0, len(raw) - 1), label="cut at")]
        else:
            at = data.draw(st.integers(0, len(raw) - 1), label="flip at")
            raw[at] ^= data.draw(st.integers(1, 255), label="xor")
    raw += data.draw(st.binary(max_size=8), label="trailing")
    path = tmp_path_factory.mktemp("wal") / "log"
    path.write_bytes(bytes(raw))
    try:
        parsed = parse_records(bytes(raw), base)
    except WALCorrupted:
        parsed = None
    wal = WriteAheadLog(path, base)
    try:
        strict = list(wal.recover(strict=True))
    except WALCorrupted:
        strict = None
    try:
        whole = list(wal.recover(cut=False))
        wal.cut_tail()  # cuts the torn tail recovery left; nothing when it found none
        torn = path.stat().st_size < len(raw)
    except WALCorrupted:
        whole, torn = None, False
    finally:
        wal.close()
    assert parsed == strict
    if parsed is not None:
        assert whole == parsed
        assert not torn
    else:
        assert whole is None or torn


@settings(deadline=None)
@given(_RECORDS, st.integers(0, 2**40), st.data())
def test_the_torn_tail_search_finds_a_record_exactly_where_parse_records_does(
    tmp_path_factory: pytest.TempPathFactory,
    records: list[tuple[int, bytes]],
    base: int,
    data: st.DataObject,
) -> None:
    # Recovery tells a torn tail from corruption by searching every byte
    # after an invalid record for a valid one. A differential test against
    # the strict parser, which shares its record check (wal._valid_at) but
    # not its search: a record starts at a position exactly when
    # parse_records reads some span from there as one record. Reached the
    # way a reader reaches it, `follow`: it reads records up to the first
    # invalid one and is refused exactly when a valid record starts after
    # it. Images with a record damaged, cut or followed by noise, so both
    # answers are drawn.
    image, _ = _image(base, records)
    raw = bytearray(image + data.draw(st.binary(max_size=24), label="noise"))
    if raw:
        at = data.draw(st.integers(0, len(raw) - 1), label="flip at")
        raw[at] ^= data.draw(st.integers(1, 255), label="xor")
    path = tmp_path_factory.mktemp("wal") / "log"
    path.write_bytes(bytes(raw))
    wal = WriteAheadLog(path, base)
    try:
        list(wal.follow(base))
        refused = False
    except WALCorrupted:
        refused = True
    finally:
        wal.close()

    def record_end(pos: int) -> int | None:
        for stop in range(pos + 1, len(raw) + 1):
            try:
                if len(parse_records(bytes(raw[pos:stop]), base + pos)) == 1:
                    return stop
            except WALCorrupted:
                continue
        return None

    invalid = 0
    while invalid < len(raw) and (stop := record_end(invalid)) is not None:
        invalid = stop
    event("an invalid record" if invalid < len(raw) else "every record valid")
    after = any(record_end(pos) is not None for pos in range(invalid + 1, len(raw)))
    assert refused == after


@settings(deadline=None)
@given(st.data())
def test_a_damaged_closed_segment_builds_or_is_corruption(
    tmp_path_factory: pytest.TempPathFactory, data: st.DataObject
) -> None:
    # The child's whole read: bytes on disk to a `.col`. A damaged segment
    # either builds (damage that cut it at a record's end, its head whole:
    # a shorter segment, built losslessly) or is WALCorrupted; never another
    # exception, and never a `.col` of records that weren't there.
    batches = data.draw(st.integers(1, 4), label="batches")
    segment = closed_segment(
        [[defined(i) for i in range(2)]]
        + [[sample_events(i, t, t / 3) for i in range(2)] for t in range(2, batches + 1)]
    )
    image = b"".join(encode_record(*record) for record in segment)
    raw = bytearray(image)
    if data.draw(st.booleans(), label="truncate"):
        raw = raw[: data.draw(st.integers(0, len(raw) - 1), label="cut at")]
    else:
        at = data.draw(st.integers(0, len(raw) - 1), label="flip at")
        raw[at] ^= data.draw(st.integers(1, 255), label="xor")
    path = tmp_path_factory.mktemp("seg") / "00000000000000000000.seg"
    path.write_bytes(bytes(raw))
    try:
        built = build_from_path(str(path), LOG, 0)
    except WALCorrupted:
        return
    rebuilt = list(expand(on_medium(built.records)))
    assert rebuilt == segment[: len(rebuilt)]
    assert len(rebuilt) < len(segment)


_OK, _FIRING = Alert.State.OK, Alert.State.FIRING
_WORD = st.text(max_size=4)
_INT64 = st.integers(-(2**63), 2**63 - 1)
# Label names from a small alphabet: Labels.of sorts them, so a group is
# always valid, and the decoder's own checks (sorted, unique) are reached
# by the damage below rather than by chance.
_GROUP = st.dictionaries(st.sampled_from(["a", "b", "é"]), _WORD, max_size=3).map(Labels.of)


# A receipt's field, sometimes at the bound (1,024 bytes of UTF-8) or one byte over it.
_FIELD = _WORD | st.sampled_from(["x" * 1_024, "é" * 512])
_RECEIPTS = st.lists(st.builds(Receipt, _FIELD, _FIELD, _WORD, _WORD), max_size=3).map(tuple)


def _deliveries_of(
    group: st.SearchStrategy[Labels | None], states: st.SearchStrategy[Alert.State]
) -> st.SearchStrategy[Delivery]:
    name = st.builds(NotificationName, _WORD, _WORD, group, st.integers(0, 2**63 - 1))
    return st.builds(Delivery, name, states, _INT64, _RECEIPTS, st.booleans())


# What the encoder writes: an alert's delivery (a group, OK or FIRING), or a
# removed check's closing (no group, OK).
_DELIVERIES = _deliveries_of(_GROUP, st.sampled_from([_OK, _FIRING])) | _deliveries_of(
    st.none(), st.just(_OK)
)


@given(st.lists(_DELIVERIES, min_size=1, max_size=4))
def test_a_valid_delivered_record_round_trips(deliveries: list[Delivery]) -> None:
    event = Delivered(tuple(deliveries))
    [recorded] = decode_record(_LSN, RecordType.DELIVERED, _encode([event]))
    assert recorded.event == event


@st.composite
def _delivered_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a DELIVERED payload (tests/delivered_bytes.py, the layout):
    whole deliveries, of which one may be spoilt where the decoder has a rule of its own
    (an ABOUT, a LAST or a STATE with no meaning or that contradicts the group, a count
    of receipts that is one off, a field over its bound or cut inside a character), and a
    payload whose count disagrees, with a byte flipped, cut or added."""
    deliveries = draw(st.lists(_DELIVERIES, min_size=1, max_size=3))
    entries = [delivery_bytes(one) for one in deliveries]
    count = len(entries)
    at = draw(st.integers(0, len(entries) - 1))
    one = deliveries[at]
    hostile = [
        "none",
        "none",
        "about",
        "last",
        "state",
        "lsn",
        "one receipt over",
        "one receipt under",
    ]
    how = draw(st.sampled_from([*hostile, "over the bound", "cut character", "count", "bytes"]))
    event(f"a DELIVERED payload spoilt: {how}")
    match how:
        case "about":
            entries[at] = delivery_bytes(one, about=draw(st.sampled_from([0, 1, 2, 255])))
        case "last":
            entries[at] = delivery_bytes(one, last=draw(st.sampled_from([2, 255])))
        case "state":  # 2 is FIRING, which a closing never is
            entries[at] = delivery_bytes(one, state=draw(st.sampled_from([0, 1, 2, 3])))
        case "lsn":  # an i64 wherever else the log keeps one
            lsn = draw(st.sampled_from([2**63 - 1, 2**63, 2**64 - 1]))
            name = dataclasses.replace(one.name, lsn=lsn)
            entries[at] = delivery_bytes(dataclasses.replace(one, name=name))
        case "one receipt over":
            entries[at] = delivery_bytes(one, receipt_count=len(one.receipts) + 1)
        case "one receipt under":
            entries[at] = delivery_bytes(one, receipt_count=max(0, len(one.receipts) - 1))
        case "over the bound" | "cut character":
            bad = b"x" * 1_025 if how == "over the bound" else "é".encode()[:1]
            fields = [bad, b"", b"", b""]
            told = b"".join(map(text, draw(st.permutations(fields))))
            entries[at] = delivery_bytes(one, receipt_count=1, receipts=told)
        case "count":
            count = draw(st.sampled_from([0, count - 1, count + 1, 2**32 - 1]))
        case _:  # nothing, or the bytes below
            pass
    data = bytearray(payload_of(entries, count=count))
    if how == "bytes":
        match draw(st.sampled_from(["flip", "cut", "append"])):
            case "flip":
                data[draw(st.integers(0, len(data) - 1))] ^= draw(st.integers(1, 255))
            case "cut":
                del data[draw(st.integers(0, len(data) - 1)) :]
            case _:
                data += draw(st.binary(min_size=1, max_size=3))
    return bytes(data)


@given(_delivered_payload())
def test_delivered_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.DELIVERED)
    with contextlib.suppress(WALCorrupted):
        told = decode_delivered(payload)
        assert all(one.name.lsn < 2**63 for one in told.deliveries)


@given(_U64, _delivered_payload())
def test_a_delivered_in_the_audit_decodes_exactly_or_is_corruption(
    lsn: int, payload: bytes
) -> None:
    # The audit's entry of a report holds the same bytes, after SOURCE_LSN|KIND|LENGTH.
    stream = struct.pack("<QBI", lsn, AuditKind.DELIVERED, len(payload)) + payload
    try:
        entries = decode_write(stream)
    except WALCorrupted:
        return
    [entry] = entries
    assert isinstance(entry, DeliveredEntry)
    assert entry.lsn == lsn
    assert encode_write(entries) == stream


@given(st.binary(max_size=80))
def test_a_record_of_type_10_is_refused_whatever_it_holds(payload: bytes) -> None:
    # The type had a meaning once, so it is never given another: its records are no log's.
    with pytest.raises(WALCorrupted, match="unknown record type 10"):
        list(decode_record(_LSN, 10, payload))


@st.composite
def _retention_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a RETENTION_FORCED payload: START|END|AT, then REASON.

    Ranges not always increasing, the reason as raw bytes (not always
    UTF-8), sometimes cut short or with bytes after it.
    """
    # Mostly a short step from START (a real range), sometimes back or none.
    start = draw(_U64)
    end = min(max(start + draw(st.integers(-2, 1 << 20)), 0), 2**64 - 1)
    at = draw(st.integers(-(2**63), 2**63 - 1))
    reason = draw(st.binary(max_size=6) | st.just(b"max_disk_bytes"))
    data = struct.pack("<QQq", start, end, at) + struct.pack("<H", len(reason)) + reason
    data += draw(st.sampled_from([b"", b"\x00"]))
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_retention_payload())
def test_retention_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.RETENTION_FORCED)


# --- scraping clusters (docs/adr/0034) ---

_SCRAPER_LABELS = st.text(min_size=1, max_size=6) | st.just("__name__")
_SCRAPERS_CONFIGS = (
    st.tuples(_SCRAPER_LABELS, _SCRAPER_LABELS, st.integers(1, 2**64 - 1))
    .filter(lambda t: t[0] != t[1] and "__name__" not in t[:2])
    .map(lambda t: ScrapersConfig(*t))
)
_LEADER_CHANGES = (
    st.tuples(st.text(max_size=6), st.none() | st.text(max_size=3), st.text(max_size=3), _U64)
    .filter(lambda t: t[1] != t[2])
    .map(lambda t: ScrapingLeaderChanged(*t))
)


@given(st.lists(_LEADER_CHANGES, min_size=1, max_size=4))
def test_a_valid_leader_change_round_trips(
    changes: list[ScrapingLeaderChanged],
) -> None:
    payload = encode_events(changes).data
    assert [r.event for r in decode_record(_LSN, RecordType.EVENTS, payload)] == changes


@given(st.none() | _SCRAPERS_CONFIGS, st.integers(-(2**63), 2**63 - 1))
def test_a_valid_scrapers_config_record_round_trips(config: ScrapersConfig | None, at: int) -> None:
    event = ScrapersConfigApplied(config, at)
    payload = encode_scrapers_config_applied(event)
    assert [r.event for r in decode_record(_LSN, RecordType.SCRAPERS_CONFIG_APPLIED, payload)] == [
        event
    ]


@st.composite
def _scrapers_config_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a SCRAPERS_CONFIG_APPLIED payload: AT|ON, then the labels and timeout.

    A flag past 1, names as raw bytes (not always UTF-8, sometimes equal,
    empty or __name__), a timeout of 0, cut short or with bytes after it.
    """
    flag = draw(st.integers(0, 2))
    data = struct.pack("<qB", draw(st.integers(-(2**63), 2**63 - 1)), flag)
    if flag:
        for _ in range(2):
            name = draw(st.binary(max_size=3) | st.sampled_from([b"a", b"b", b"__name__"]))
            data += struct.pack("<H", len(name)) + name
        data += struct.pack("<Q", draw(st.integers(0, 2) | _U64))
    data += draw(st.sampled_from([b"", b"\x00"]))
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_scrapers_config_payload())
def test_scrapers_config_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.SCRAPERS_CONFIG_APPLIED)


@st.composite
def _segment_compacted_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a SEGMENT_COMPACTED payload: START|END|SIZE, then 32 bytes
    of hash.

    Ranges not always increasing, sizes sometimes 0, the hash sometimes short
    or long, sometimes cut or followed by a byte: the fixed size is what the
    decoder must hold to.
    """
    start = draw(_U64)
    end = min(max(start + draw(st.integers(-2, 1 << 20)), 0), 2**64 - 1)
    size = draw(st.one_of(st.just(0), st.integers(1, 1 << 30), _U64))
    data = struct.pack("<QQQ", start, end, size) + draw(st.binary(min_size=30, max_size=34))
    data += draw(st.sampled_from([b"", b"\x00"]))
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_segment_compacted_payload())
def test_segment_compacted_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.SEGMENT_COMPACTED)


@given(_U64, st.integers(1, 2**32), st.binary(min_size=32, max_size=32), st.integers(1, 2**64 - 1))
def test_a_valid_segment_compacted_record_round_trips(
    start: int, length: int, digest: bytes, size: int
) -> None:
    assume(start + length < 2**64)
    event = SegmentCompacted(start, start + length, digest, size)
    payload = encode_segment_compacted(event)
    assert [r.event for r in decode_record(_LSN, RecordType.SEGMENT_COMPACTED, payload)] == [event]


@given(_U64, st.integers(1, 2**32), st.integers(-(2**63), 2**63 - 1), st.text(max_size=20))
def test_a_valid_retention_forced_record_round_trips(
    start: int, length: int, at: int, reason: str
) -> None:
    assume(start + length < 2**64)
    event = RetentionForced(start, start + length, reason, at)
    payload = encode_retention_forced(event)
    assert [r.event for r in decode_record(_LSN, RecordType.RETENTION_FORCED, payload)] == [event]


@st.composite
def _drop_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a SERIES_DROPPED payload: REASON|AT, NOTE, COUNT, IDS.

    Reason codes past the two there are, ids not always ascending, counts
    that lie, a TTL with a note, a note that isn't UTF-8, cut short or
    followed by more bytes.
    """
    ids = draw(st.lists(st.integers(0, 6), max_size=4))
    ids = sorted(set(ids)) if draw(st.booleans()) else ids
    note = draw(st.binary(max_size=4) | st.just(b""))
    count = len(ids) + draw(st.sampled_from([0, 0, 0, 1, -1])) if ids else draw(st.integers(0, 2))
    data = struct.pack("<Bq", draw(st.integers(0, 3)), draw(st.integers(-(2**63), 2**63 - 1)))
    data += struct.pack("<H", len(note)) + note + struct.pack("<I", max(count, 0))
    data += b"".join(struct.pack("<Q", i) for i in ids)
    data += draw(st.sampled_from([b"", b"\x00"]))
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(_drop_payload())
def test_drop_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.SERIES_DROPPED)


@given(
    st.sets(_U64, min_size=1, max_size=20).map(sorted),
    st.sampled_from(DropReason),
    st.text(max_size=20),
    st.integers(-(2**63), 2**63 - 1),
)
def test_a_valid_series_dropped_record_round_trips(
    ids: list[int], reason: DropReason, note: str, at: int
) -> None:
    event = SeriesDropped(
        tuple(SeriesId(i) for i in ids), reason, "" if reason is DropReason.TTL else note, at
    )
    [payload] = encode_series_dropped(event)
    assert [r.event for r in decode_record(_LSN, RecordType.SERIES_DROPPED, payload)] == [event]


_I64 = st.integers(-(2**63), 2**63 - 1)
# Any error ErrorValue.of can give: a type up to 128 characters and a message up to 512, of any width.
_ERRORS = st.builds(
    ErrorValue, st.text(max_size=MAX_ERROR_TYPE), st.text(max_size=MAX_ERROR_MESSAGE)
)
_PROBLEM_LABELS = st.dictionaries(st.text(max_size=4), st.text(max_size=4), max_size=3).map(
    Labels.of
)
# NaN of any payload, both infinities and both zeros: a cause's value is
# kept bit for bit, and only bytes can say it was.
_ANY_FLOAT = _U64.map(lambda bits: struct.unpack("<d", struct.pack("<Q", bits))[0]) | st.floats()


@given(
    st.text(max_size=12),
    _U64,
    st.none() | st.tuples(_PROBLEM_LABELS, _U64, _ANY_FLOAT),
    _ERRORS,
    _I64,
)
def test_a_valid_check_quarantined_record_round_trips(
    identity: str,
    failed_lsn: int,
    cause: tuple[Labels, int, float] | None,
    error: ErrorValue,
    at: int,
) -> None:
    # The cause at the failed LSN, as CheckQuarantined requires.
    at_failed = None if cause is None else QuarantineCause(*cause, failed_lsn)
    payload = encode_check_quarantined(CheckQuarantined(identity, failed_lsn, at_failed, error, at))
    # In a record after the one it failed on: anywhere else it is refused.
    [recorded] = decode_record(failed_lsn + 1, RecordType.CHECK_QUARANTINED, payload)
    # As bytes, not events: NaN != NaN, so an event holding one never equals itself.
    assert isinstance(recorded.event, CheckQuarantined)
    assert encode_check_quarantined(recorded.event) == payload


@given(st.text(max_size=6), st.text(max_size=6), st.none() | _PROBLEM_LABELS, _U64, _ERRORS, _I64)
def test_a_valid_delivery_failed_record_round_trips(
    check: str, version: str, group: Labels | None, lsn: int, error: ErrorValue, at: int
) -> None:
    event = DeliveryFailed(check, version, group, lsn, error, at)
    payload = encode_delivery_failed(event)
    assert [r.event for r in decode_record(_LSN, RecordType.DELIVERY_FAILED, payload)] == [event]


@given(_I64)
def test_a_valid_delivery_restored_record_round_trips(at: int) -> None:
    payload = encode_delivery_restored(DeliveryRestored(at))
    assert [r.event for r in decode_record(_LSN, RecordType.DELIVERY_RESTORED, payload)] == [
        DeliveryRestored(at)
    ]


# The shapes below damage one thing at a time, mostly: each corruption is
# rare, so most payloads are valid but for one field, which is where a
# decoder that accepts too much shows (a flag of 2 read as 1, say). With
# every corruption at even odds, almost every payload had several, and the
# first one refused hid the rest: found by removing a refusal and seeing
# the fuzz still pass.
class _Draw(Protocol):
    """A composite's `draw` or a test's `data.draw`: hypothesis types them apart
    (`DrawFn` and a method), and the helpers below take either."""

    def __call__[T](self, strategy: st.SearchStrategy[T], /) -> T: ...


def _rarely(draw: _Draw) -> bool:
    # sampled_from, not integers(0, 7) == 0: Hypothesis draws small integers,
    # 0 above all, far more often than the rest, so that was not rare.
    return draw(st.sampled_from([False] * 7 + [True]))


def _raw_str(draw: st.DrawFn) -> bytes:
    """A u16-length string: rarely bytes that aren't UTF-8, or a length that lies."""
    raw = draw(st.binary(max_size=4)) if _rarely(draw) else draw(st.text(max_size=3)).encode()
    return struct.pack("<H", len(raw) + _rarely(draw)) + raw


def _raw_labels(draw: st.DrawFn) -> bytes:
    """Labels as pairs: not always sorted or unique; rarely a count that lies."""
    pairs = draw(st.integers(0, 2))
    return struct.pack("<I", pairs + _rarely(draw)) + b"".join(
        _raw_str(draw) for _ in range(2 * pairs)
    )


def _raw_error(draw: st.DrawFn) -> bytes:
    """TYPE, then a MESSAGE, each rarely a little past the characters we cut to
    (128 and 512)."""
    if _rarely(draw):
        name = draw(st.sampled_from([b"E" * 129, "ü".encode() * 129]))
        type_ = struct.pack("<H", len(name)) + name
    else:
        type_ = _raw_str(draw) if draw(st.booleans()) else _str_bytes("ü" * 128)
    if _rarely(draw):
        message = draw(st.sampled_from([b"x" * 513, "ü".encode() * 513]))
    else:
        message = draw(st.sampled_from([b"", b"m", b"x" * 512, "ü".encode() * 512]))
    return type_ + struct.pack("<H", len(message)) + message


def _str_bytes(text: str) -> bytes:
    raw = text.encode()
    return struct.pack("<H", len(raw)) + raw


def _cut_or_tail(draw: st.DrawFn, data: bytes) -> bytes:
    """The payload, rarely cut short or followed by a byte."""
    if _rarely(draw):
        return data[: draw(st.integers(0, len(data)))]
    return data + b"\x00" if _rarely(draw) else data


@st.composite
def _quarantined_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a CHECK_QUARANTINED payload: AT|FAILED_LSN|HAS_CAUSE, IDENTITY,
    then the cause (TIMESTAMP|VALUE|LSN, LABELS) when the flag says so, then the error.

    A flag past 1 (with a cause after it, so a decoder reading it as 1
    would decode the rest), rarely a cause where the flag says none or none
    where it says one, rarely a cause at another LSN than the failed one,
    any value bits, rarely cut short or with a byte after.
    """
    flag, failed_lsn = draw(st.integers(0, 2)), draw(_U64)
    data = struct.pack("<qQB", draw(_I64), failed_lsn, flag) + _raw_str(draw)
    if (flag > 0) != _rarely(draw):
        lsn = draw(_U64) if _rarely(draw) else failed_lsn
        data += struct.pack("<QQQ", draw(_U64), draw(_U64), lsn) + _raw_labels(draw)
    return _cut_or_tail(draw, data + _raw_error(draw))


@given(_quarantined_payload())
def test_check_quarantined_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.CHECK_QUARANTINED)


@st.composite
def _failed_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a DELIVERY_FAILED payload: AT|LSN|KIND, CHECK, VERSION, the
    GROUP for KIND 0, then the error.

    A kind past 1, with or without a group after it, so a decoder reading
    it as 0 or as 1 would decode the rest; rarely a group where the kind
    says none or none where it says one; rarely cut short or with a byte after.
    """
    kind = draw(st.integers(0, 2))
    data = struct.pack("<qQB", draw(_I64), draw(_U64), kind) + _raw_str(draw) + _raw_str(draw)
    grouped = kind == 0 or (kind == 2 and draw(st.booleans()))
    if grouped != _rarely(draw):
        data += _raw_labels(draw)
    return _cut_or_tail(draw, data + _raw_error(draw))


@given(_failed_payload())
def test_delivery_failed_shaped_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.DELIVERY_FAILED)


# --- decisions in an EVENTS record --------------------------------------------
#
# Valid units, [SeriesDefined?, SampleAppended, decisions...], built field by
# field, then (mostly) one field damaged: BACK off by one or onto a
# definition, a decision of another series than its sample, an illegal
# phase pair, a count of 0 or a count of 2 on an opened window, identities
# swapped, a phase change dropped from before its alert change or written
# twice, an alert pair other than OK <-> FIRING, a check name that is not
# UTF-8; and rarely the payload cut short or followed by a byte. Each is
# rare, so the first refusal doesn't hide the rest (see _rarely).

# (from, to) codes of the sample-caused moves, and whether each opens a window.
_LEGAL_PAIRS = [
    (0, 1, True),
    (1, 0, False),
    (1, 2, False),
    (0, 2, False),
    (2, 3, True),
    (3, 2, False),
    (3, 0, False),
    (2, 0, False),
    (1, 1, True),
    (3, 3, True),
]
# The alert pair each crossing move may carry: (OK, FIRING) into FIRING,
# (FIRING, OK) out of it.
_ALERT_PAIRS = {(0, 2): (0, 2), (1, 2): (0, 2), (2, 0): (2, 0), (3, 0): (2, 0)}
_MUTATIONS = [
    "back+1",
    "back-1",
    "back onto a definition",
    "another series",
    "phase pair",
    "count 0",
    "count 2",
    "identities swapped",
    "phase change dropped",
    "phase change twice",
    "alert pair",
    "alert reversed",
    "phase change not crossing",
    "definition after the sample",
    "check not UTF-8",
    "group damaged",
]
# The damage no record the encoder writes can hold; the others may draw a
# legal value again (a phase pair, a count of 2 on a window that waited).
# The sample-caused moves that neither fire nor resolve an alert.
_NOT_CROSSING = [(f, t, o) for f, t, o in _LEGAL_PAIRS if (f, t) not in _ALERT_PAIRS]
_ALWAYS_REFUSED = frozenset(_MUTATIONS) - {"phase pair", "count 2", "alert pair", "group damaged"}
_GROUPS = st.dictionaries(st.text(min_size=1, max_size=2), st.text(max_size=2), max_size=2)


def _labels_bytes(pairs: dict[str, str]) -> bytes:
    """Labels as the log writes them: COUNT u32, then NAME and VALUE, sorted by name."""
    return struct.pack("<I", len(pairs)) + b"".join(
        _str_bytes(name) + _str_bytes(value) for name, value in sorted(pairs.items())
    )


def _decision_bytes(decision: Mapping[str, Any], back: int) -> bytes:
    head = struct.pack("<HQBB", back, decision["series"], decision["from"], decision["to"])
    names = _str_or_raw(decision["check"]) + _str_or_raw(decision["version"])
    if decision["kind"] == "phase":
        window = struct.pack("<QI", decision["since"], decision["count"])
        return b"\x03" + head + window + names
    labels: bytes = decision["labels"]
    return b"\x04" + head + names + labels


def _str_or_raw(value: str | bytes) -> bytes:
    raw = value if isinstance(value, bytes) else value.encode()
    return struct.pack("<H", len(raw)) + raw


@st.composite
def _decision_units(draw: st.DrawFn) -> list[dict[str, Any]]:
    units: list[dict[str, Any]] = []
    for _ in range(draw(st.integers(1, 3))):
        series = draw(st.integers(1, 3))
        # In canonical order: by `check@version` as one string. Biased to
        # names one of which extends the other, where that order and the
        # tuple (check, version) differ. A version holds no "@" (a real one
        # is 16 hex digits), so distinct identities are distinct strings.
        names = st.text(max_size=2) | st.sampled_from(["a", "a-b", "a0", "a~"])
        versions = st.text(
            alphabet=st.characters(codec="utf-8", blacklist_characters="@"), max_size=2
        )
        identities = sorted(
            draw(st.sets(st.tuples(names, versions), max_size=3)),
            key=lambda i: f"{i[0]}@{i[1]}",
        )
        groups = []
        for check, version in identities:
            frm, to, opens = draw(st.sampled_from(_LEGAL_PAIRS))
            count = 1 if opens else draw(st.sampled_from([1, 2, 2**32 - 1]))
            phase = dict(
                kind="phase",
                series=series,
                check=check,
                version=version,
                since=draw(st.sampled_from([0, 15, 2**64 - 1])),
                count=count,
                delta=0,
                onto_definition=False,
            )
            phase["from"], phase["to"] = frm, to
            alert = None
            if (frm, to) in _ALERT_PAIRS and draw(st.booleans()):
                alert = dict(
                    kind="alert",
                    series=series,
                    check=check,
                    version=version,
                    labels=_labels_bytes(draw(_GROUPS)),
                    delta=0,
                    onto_definition=False,
                )
                alert["from"], alert["to"] = _ALERT_PAIRS[frm, to]
            groups.append([phase] + ([alert] if alert else []))
        units.append(
            dict(
                definition=draw(st.booleans()),
                series=series,
                t=draw(st.integers(0, 2**64 - 1)),
                value=draw(st.floats(allow_nan=False)),
                groups=groups,
            )
        )
    return units


def _mutate(draw: st.DrawFn, units: list[dict[str, Any]]) -> str:
    """Damage one field of the units in place; the mutation's name, or "none"
    when the drawn one has nothing to damage (no decision of its kind)."""
    # "phase change not crossing" four times as likely as the rest: a wrong
    # crossing rule hides in its damage only, split over six phase moves and
    # two alert moves. At even odds a mutant accepting an alert change after
    # RESOLVING_CANCELLED survived this file.
    how = draw(st.sampled_from(["none", *_MUTATIONS, *["phase change not crossing"] * 3]))
    places = [(u, g, d) for u in units for g in u["groups"] for d in g]
    phases = [p for p in places if p[2]["kind"] == "phase"]
    alerts = [p for p in places if p[2]["kind"] == "alert"]
    swappable = [u for u in units if len(u["groups"]) > 1]
    by_mutation: dict[str, list[Any]] = {
        "phase pair": phases,
        "count 0": phases,
        "count 2": phases,
        "phase change twice": phases,
        "phase change dropped": alerts,
        "alert pair": alerts,
        "alert reversed": alerts,
        "phase change not crossing": phases,
        "group damaged": alerts,
        "identities swapped": swappable,
    }
    candidates = by_mutation.get(how, places)
    if how == "none" or not candidates:
        return "none"
    picked = draw(st.sampled_from(candidates))
    if how == "identities swapped":
        picked["groups"][0], picked["groups"][1] = picked["groups"][1], picked["groups"][0]
        return how
    unit, group, d = picked
    match how:
        case "back+1":
            d["delta"] = 1
        case "back-1":
            d["delta"] = -1
        case "back onto a definition":
            unit["definition"], d["onto_definition"] = True, True
        case "another series":
            d["series"] = d["series"] % 3 + 1
        case "phase pair":
            d["from"], d["to"] = draw(st.integers(0, 4)), draw(st.integers(0, 4))
        case "count 0":
            d["count"] = 0
        case "count 2":
            d["count"] = 2
        case "phase change dropped":
            group.pop(0)
        case "phase change twice":
            group.insert(0, dict(d))
        case "alert pair":
            d["from"], d["to"] = draw(st.integers(0, 3)), draw(st.integers(0, 3))
        case "alert reversed":
            d["from"], d["to"] = d["to"], d["from"]
        case "phase change not crossing":
            # A phase change that crosses nothing, carrying an alert change
            # either way. Mostly RESOLVING -> FIRING (RESOLVING_CANCELLED):
            # into FIRING, but the alert was open already, so a crossing rule
            # that takes "into FIRING" for "fires the alert" accepts it.
            # Measured: the event() counts below.
            frm, to, opens = draw(st.sampled_from([(3, 2, False)] * 10 + _NOT_CROSSING))
            d.update({"from": frm, "to": to, "count": 1 if opens else 2})
            alert: dict[str, Any] = dict(d, kind="alert", labels=_labels_bytes({}), delta=0)
            alert["from"], alert["to"] = draw(st.sampled_from([(0, 2), (2, 0)]))
            group[1:2] = [alert]
            event(f"not crossing: {frm}->{to} carries alert {alert['from']}->{alert['to']}")
        case "definition after the sample":
            unit["definition"] = "after"
        case "check not UTF-8":
            d["check"] = b"\xff"
        case "group damaged":
            d["labels"] = _raw_labels(draw)
        case _:
            pass  # damaged above, or nothing to damage
    return how


def _serialize(units: list[dict[str, Any]]) -> tuple[bytes, list[tuple[int, int]]]:
    """The payload, and (offset, length) of each decision entry in it."""
    parts, size, places = [], 0, []
    for unit in units:
        definition = b"\x01" + struct.pack("<QB", unit["series"], 1) + b"\x08__name__\x03cpu"
        definition_at = size
        if unit["definition"] is True:
            parts.append(definition)
            size += len(definition)
        sample_at = size
        entry = b"\x00" + struct.pack("<QQd", unit["series"], unit["t"], unit["value"])
        parts.append(entry)
        size += len(entry)
        if unit["definition"] == "after":
            # Between the sample and its decisions, where no unit puts one.
            parts.append(definition)
            size += len(definition)
        for group in unit["groups"]:
            for d in group:
                back = size - (definition_at if d["onto_definition"] else sample_at) + d["delta"]
                entry = _decision_bytes(d, back)
                parts.append(entry)
                places.append((size, len(entry)))
                size += len(entry)
    return b"".join(parts), places


@st.composite
def _decision_payload(draw: st.DrawFn) -> tuple[bytes, list[tuple[int, int]], str]:
    """(payload, (offset, length) of each decision entry, the damage done)."""
    units = draw(_decision_units())
    how = _mutate(draw, units)
    event(f"mutation: {how}")
    payload, places = _serialize(units)
    damaged = _cut_or_tail(draw, payload)
    return damaged, places, how if damaged == payload else "cut or tail"


def _causes_hold(recorded: list[Recorded]) -> None:
    """Every decision decoded points at the nearest sample before it, of its series."""
    nearest: Recorded[SampleAppended] | None = None
    for r in recorded:
        if holds(r, SampleAppended):
            nearest = r
        elif isinstance(r.event, SeriesPhaseChanged | AlertChanged):
            assert nearest is not None
            assert r.cause == nearest.lsn
            assert r.event.series_id == nearest.event.series_id
        else:
            assert r.cause is None


@settings(max_examples=examples(300))
@given(_decision_payload())
def test_decision_shaped_events_payload_decodes_exactly_or_is_corruption(
    drawn: tuple[bytes, list[tuple[int, int]], str],
) -> None:
    payload, _, how = drawn
    try:
        recorded = list(decode_record(_LSN, RecordType.EVENTS, payload))
    except WALCorrupted:
        event("refused")
        assert how != "none"  # valid units, undamaged, are read
        return
    event("accepted")
    # Judged by the damage done, not only by the encoder: an encoder and a
    # decoder that share one wrong rule would still agree with each other.
    assert how not in _ALWAYS_REFUSED
    assert _encode([r.event for r in recorded]) == payload
    _causes_hold(recorded)


def _entry_decodes_exactly_or_refuses(lsn: int, item: bytes) -> None:
    from gregoreo.facts.infrastructure import decision_codec
    from gregoreo.facts.infrastructure.event_log import decode_entry

    try:
        recorded = decode_entry(lsn, item)
    except WALCorrupted:
        event("refused")
        return
    event("accepted")
    assert recorded.lsn == lsn
    if isinstance(recorded.event, SeriesPhaseChanged | AlertChanged):
        assert recorded.cause is not None  # a decision names its sample
        back = lsn - recorded.cause
        assert item[:1] + decision_codec.encode(recorded.event, back) == item
    else:
        assert recorded.cause is None
        assert encode_events([recorded.event]).data == item
        assert not isinstance(recorded.event, SampleAppended)


@settings(max_examples=examples(300))
@given(_decision_payload(), st.data())
def test_a_decision_entry_alone_decodes_exactly_or_is_corruption(
    drawn: tuple[bytes, list[tuple[int, int]], str], data: st.DataObject
) -> None:
    # What a `.col` does with a non-sample entry: decodes it without its
    # neighbours. Only the entry-level rules apply, so a BACK off by one
    # still decodes, to a cause one byte off.
    payload, places, _ = drawn
    places = [(at, n) for at, n in places if at < len(payload)]
    if not places:
        return
    at, n = data.draw(st.sampled_from(places), label="entry")
    item = bytearray(payload[at : at + n])
    if _rarely(data.draw):
        # One byte of it flipped: a field the generator never damages (the
        # series, SINCE, a string's length) gets its turn.
        flip = data.draw(st.integers(0, len(item) - 1), label="flip at")
        item[flip] ^= data.draw(st.integers(1, 255), label="xor")
    _entry_decodes_exactly_or_refuses(_LSN + HEADER_SIZE + at, bytes(item))


@given(st.sampled_from([b"\x03", b"\x04", b""]), st.binary(max_size=80))
def test_any_bytes_as_one_entry_decode_exactly_or_are_corruption(head: bytes, tail: bytes) -> None:
    _entry_decodes_exactly_or_refuses(_LSN + HEADER_SIZE + 0xFFFF, head + tail)


# Any text, lone surrogates included (st.text leaves them out).
_ANY_TEXT = st.lists(st.integers(0, 0x10FFFF), max_size=600).map(lambda cs: "".join(map(chr, cs)))


class _Raising(Exception):
    @override
    def __str__(self) -> str:
        raise RuntimeError("no")


@given(text=_ANY_TEXT, raising=st.booleans())
def test_an_error_value_is_made_from_any_exception_and_can_be_written(
    text: str, *, raising: bool
) -> None:
    # A quarantine is written whatever the check raised (docs/adr/0007).
    error = ErrorValue.of(_Raising() if raising else ValueError(text))
    assert len(error.message) <= MAX_ERROR_MESSAGE
    event = CheckQuarantined("c@1", 0, None, error, 0)
    payload = encode_check_quarantined(event)
    assert [r.event for r in decode_record(_LSN, RecordType.CHECK_QUARANTINED, payload)] == [event]


@given(st.binary(max_size=10))
def test_any_delivery_restored_payload_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    _decodes_exactly_or_refuses(payload, RecordType.DELIVERY_RESTORED)


@st.composite
def _catalog_payload(draw: st.DrawFn) -> bytes:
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
def test_any_catalog_record_decodes_exactly_or_is_corruption(payload: bytes, rtype: int) -> None:
    try:
        entries = decode_catalog(rtype, payload)
    except WALCorrupted:
        return
    assert rtype == RecordType.DEFINITIONS
    assert encode_catalog(entries) == payload


@st.composite
def _catalog_drops_payload(draw: st.DrawFn) -> bytes:
    """Bytes shaped like a CATALOG_DROPS payload: DROP_LSN, COUNT, IDS.

    Counts that lie (zero too), ids not always ascending or unique, cut
    short or followed by more bytes.
    """
    ids = draw(st.lists(st.integers(0, 6), max_size=4))
    ids = sorted(set(ids)) if draw(st.booleans()) else ids
    count = max(len(ids) + draw(st.sampled_from([0, 0, 0, 1, -1])), 0)
    data = struct.pack("<QI", draw(_U64), count) + b"".join(struct.pack("<Q", i) for i in ids)
    data += draw(st.sampled_from([b"", b"\x00"]))
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


@given(st.binary(max_size=512) | _catalog_drops_payload(), _RECORD_TYPES)
def test_any_catalog_drops_record_decodes_exactly_or_is_corruption(
    payload: bytes, rtype: int
) -> None:
    try:
        lsn, ids = decode_catalog_drops(rtype, payload)
    except WALCorrupted:
        return
    assert rtype == RecordType.CATALOG_DROPS
    assert encode_catalog_drops(lsn, ids) == payload


# --- check state and snapshots (docs/adr/0026) --------------------------------


# One check per debounce form: a decoded state must be one the machine can
# carry on from, whichever form the check that restores it uses. Decoding
# exactly is not enough: a PENDING state without a window round-trips, and
# only the next sample under a Duration debounce finds out it has no start.
_ONE_OF_EACH_DEBOUNCE = [
    Check("c", {}, 1.0, debounce=d, resolve_debounce=d, max_gap=60)
    for d in (Samples(3), Duration(30))
]


def _series_state_holds(data: bytes, timestamp: int, value: float) -> None:
    try:
        state = SeriesState.decode(data)
    except MalformedState:
        return
    assert SeriesState.encode(state) == data
    # Only OK is a state before any sample: every other phase decodes with
    # its last sample, HAS_LAST_SEEN set (the byte after COUNT).
    assert isinstance(state, SeriesState.OK) or data[14] == 1
    for check in _ONE_OF_EACH_DEBOUNCE:
        after = check.evaluate(state, Sample(timestamp, value))
        assert SeriesState.decode(SeriesState.encode(after)) == after


_NEXT_VALUE = st.sampled_from([0.5, 1.0, 2.0])  # below, at and above the threshold


@given(st.binary(max_size=40), _U64, _NEXT_VALUE)
def test_any_series_state_decodes_exactly_or_is_refused(
    data: bytes, timestamp: int, value: float
) -> None:
    _series_state_holds(data, timestamp, value)


@st.composite
def _series_state_bytes(draw: st.DrawFn) -> bytes:
    """23 bytes (PHASE|HAS_SINCE|SINCE|COUNT|HAS_LAST_SEEN|LAST_SEEN) with every
    field drawn around its valid values: a count of 0, 1 or the most, so
    both mixes of count and since that are refused are drawn too."""
    flag = st.integers(0, 2)
    value = st.sampled_from([0, 1, 2**64 - 1]) | _U64
    count = st.sampled_from([0, 1, 2, 2**32 - 1]) | st.integers(0, 2**32 - 1)
    return struct.pack(
        "<BBQIBQ",
        draw(st.integers(0, 4)),
        draw(flag),
        draw(value),
        draw(count),
        draw(flag),
        draw(value),
    )


# Known hostile: each phase entered by a sample, its window right, but no
# last sample; refused.
_NO_LAST_SAMPLE = [
    struct.pack("<BBQIBQ", 1, 1, 0, 1, 0, 0),
    struct.pack("<BBQIBQ", 2, 0, 0, 0, 0, 0),
    struct.pack("<BBQIBQ", 3, 1, 0, 1, 0, 0),
]


@given(
    _series_state_bytes() | st.sampled_from(_NO_LAST_SAMPLE),
    st.sampled_from([0, 1, 100, 2**64 - 1]) | _U64,
    _NEXT_VALUE,
)
def test_threshold_shaped_state_decodes_exactly_or_is_refused(
    data: bytes, timestamp: int, value: float
) -> None:
    _series_state_holds(data, timestamp, value)


class _AllLabels(dict[SeriesId, Labels]):
    def __missing__(self, series_id: SeriesId) -> Labels:
        return Labels(())


@st.composite
def _check_snapshot_bytes(draw: st.DrawFn) -> bytes:
    """A check snapshot's shape: COUNT, then SERIES_ID|LENGTH|state per series."""
    states = st.binary(max_size=8) | st.just(SeriesState.encode(_THRESHOLD_STATE))
    entries = [
        struct.pack("<QI", draw(st.integers(0, 4)), n) + body
        for body in draw(st.lists(states, max_size=3))
        for n in [draw(st.just(len(body)) | st.integers(0, 20))]
    ]
    count = draw(st.integers(0, 4) | st.just(len(entries)))
    data = struct.pack("<I", count) + b"".join(entries)
    cut = draw(st.integers(0, len(data)))
    return data[:cut] if draw(st.booleans()) else data


_THRESHOLD_STATE = SeriesState.decode(bytes(23))


@given(st.binary(max_size=64) | _check_snapshot_bytes())
def test_any_check_snapshot_restores_exactly_or_is_refused(data: bytes) -> None:
    check = Check("c", {}, 1.0)
    try:
        check.restore(data, _AllLabels())
    except MalformedState:
        assert check.states() == {}  # all or nothing
        return
    assert check.snapshot() == data


_TEXT = st.text(max_size=6)
_ALERT_STATES = st.sampled_from([Alert.State.OK, Alert.State.FIRING])
_LABELS = st.dictionaries(_TEXT, _TEXT, max_size=3).map(Labels.of)

_ALERTS = _ALERT_STATES.flatmap(
    lambda to: (
        st.builds(
            AlertTransition,
            _TEXT,
            _TEXT,
            _LABELS,
            st.just(Alert.State.FIRING if to is Alert.State.OK else Alert.State.OK),
            st.just(to),
            _I64,
            _U64,
            _U64.map(SeriesId),
            _LABELS,
            st.floats(allow_nan=False),
            st.just(Cause.SAMPLE),
        )
        | st.builds(
            AlertTransition,
            _TEXT,
            _TEXT,
            _LABELS,
            st.just(Alert.State.FIRING),
            st.just(Alert.State.OK),
            _I64,
            _U64,
            _U64.map(SeriesId),
            _LABELS,
            st.just(None),
            st.just(Cause.SERIES_DROPPED),
        )
    )
)
_CHECK_CLOSINGS = st.builds(CheckClosing, _TEXT, _TEXT, _I64)


@st.composite
def _problems(
    draw: st.DrawFn, below: int
) -> tuple[Recorded[CheckQuarantined] | Recorded[DeliveryFailed], ...]:
    """Open problems as a snapshot at LSN `below` holds them: one per kind and
    subject (quarantines of distinct identities, at most one failing
    delivery), each opened by a fact below the snapshot, a quarantine's
    failed LSN below its fact's; a quarantine maybe with a second, later
    fact failing earlier (what recovery writes for an earlier L'). No NaN
    in a cause: the round trip compares snapshots, and NaN != NaN (its bits
    are fuzzed on the record)."""
    if below < 2:
        return ()
    identities = draw(st.lists(_TEXT, unique=True, max_size=2))
    kinds: list[str | None] = [*identities, *([None] if draw(st.booleans()) else [])]
    # At most one problem per LSN below the snapshot: a narrow range keeps
    # the first of a shuffled list, so every kind still comes up.
    kinds = draw(st.permutations(kinds))[: below - 1]
    event(f"problem kinds {len(kinds)}")
    lsns = draw(
        st.lists(
            st.integers(1, below - 1), unique=True, min_size=len(kinds), max_size=len(kinds)
        ).map(sorted)
    )

    def quarantine(identity: str, failed_lsn: int) -> CheckQuarantined:
        cause = draw(
            st.none()
            | st.builds(
                QuarantineCause,
                _PROBLEM_LABELS,
                _U64,
                st.floats(allow_nan=False),
                st.just(failed_lsn),
            )
        )
        return CheckQuarantined(identity, failed_lsn, cause, draw(_ERRORS), draw(_I64))

    problems: list[Recorded[CheckQuarantined] | Recorded[DeliveryFailed]] = []
    for lsn, identity in zip(lsns, kinds, strict=True):
        if identity is None:
            group = draw(st.none() | _PROBLEM_LABELS)
            check, version = draw(_TEXT), draw(_TEXT)
            failing = DeliveryFailed(check, version, group, draw(_U64), draw(_ERRORS), draw(_I64))
            problems.append(Recorded(lsn, failing))
        else:
            problems.append(Recorded(lsn, quarantine(identity, draw(st.integers(0, lsn - 1)))))
    for first in list(problems):
        used = {entry.lsn for entry in problems}
        free = [lsn for lsn in range(first.lsn + 1, min(below, first.lsn + 64)) if lsn not in used]
        quarantined = first.event
        if not isinstance(quarantined, CheckQuarantined):
            continue
        failed = quarantined.failed_lsn
        if failed > 0 and free and draw(st.booleans()):
            second = draw(st.sampled_from(free))
            identity = quarantined.identity
            problems.append(
                Recorded(second, quarantine(identity, draw(st.integers(0, failed - 1))))
            )
    return tuple(sorted(problems, key=lambda entry: entry.lsn))


@pytest.mark.parametrize("below", [2, 3, 4])
@settings(derandomize=True, max_examples=300, deadline=None)
@given(st.data())
def test_problems_never_ask_for_more_lsns_than_the_range_holds(
    below: int, data: st.DataObject
) -> None:
    """A small snapshot LSN leaves few distinct LSNs below it: the strategy
    must draw as many problems as fit, never fail with InvalidArgument.
    Derandomized, so the narrow ranges are always exercised."""
    problems = data.draw(_problems(below))
    lsns = [entry.lsn for entry in problems]
    assert len(set(lsns)) == len(lsns)
    assert all(1 <= lsn < below for lsn in lsns)


_HASHES = st.binary(min_size=32, max_size=32)


@st.composite
def _manifests(draw: st.DrawFn, below: int) -> tuple[ManifestEntry, ...]:
    """A manifest as a snapshot at LSN `below` holds it: closed segments,
    contiguous and oldest first, the last ending at or below `below`; each
    a `.seg` (no physical hash, its size END - START) or a `.col` (a
    physical hash, any size), with or without a newest sample time."""
    if below < 1:
        return ()
    bounds = draw(st.lists(st.integers(0, below), min_size=2, max_size=5, unique=True).map(sorted))

    def entry(start: int, end: int) -> ManifestEntry:
        newest = draw(st.none() | _U64)
        if draw(st.booleans()):
            event("manifest .col")
            size = draw(st.integers(1, 2**64 - 1))
            return ManifestEntry(
                start,
                end,
                draw(_HASHES),
                compacted=True,
                physical_hash=draw(_HASHES),
                newest_timestamp=newest,
                size=size,
            )
        event("manifest .seg")
        return ManifestEntry(
            start,
            end,
            draw(_HASHES),
            compacted=False,
            physical_hash=None,
            newest_timestamp=newest,
            size=end - start,
        )

    return tuple(entry(a, b) for a, b in itertools.pairwise(bounds))


@st.composite
def _newest_samples(
    draw: st.DrawFn, last_timestamps: dict[SeriesId, int], below: int
) -> dict[SeriesId, tuple[Sample, int]]:
    """Newest samples as a snapshot at LSN `below` holds them: some of its
    series, each at that series' newest time, any value bits (NaN payloads,
    -0.0, the infinities), written below the snapshot."""
    if below < 1 or not last_timestamps:
        return {}
    series = draw(st.lists(st.sampled_from(sorted(last_timestamps)), unique=True))
    return {
        series_id: (
            Sample(last_timestamps[series_id], _float_of(draw(_U64))),
            draw(st.integers(0, below - 1)),
        )
        for series_id in series
    }


def _float_of(bits: int) -> float:
    value: float = struct.unpack("<d", struct.pack("<Q", bits))[0]
    return value


@st.composite
def _owed(draw: st.DrawFn, below: int) -> tuple[Notification, ...]:
    """What a snapshot at LSN `below` owes: decided before it, in the order it is sent."""
    if below < 1:
        return ()
    lsns = st.integers(0, below - 1) | st.integers(max(0, below - 3), below - 1)
    drawn = draw(st.lists(st.tuples(_ALERTS | _CHECK_CLOSINGS, lsns), max_size=4))
    owed = [dataclasses.replace(one, lsn=lsn) for one, lsn in drawn]
    by_order = {NotificationName.of(one).order: one for one in owed}
    return tuple(by_order[order] for order in sorted(by_order))


@st.composite
def _definitions_in_force(draw: st.DrawFn, below: int) -> dict[str, Recorded[CheckDefined]]:
    """The definitions a snapshot at LSN `below` holds, by name: each written before it."""
    count = draw(st.sampled_from([0, 1, 1, 2, 3])) if below >= 1 else 0
    lsns = st.integers(0, below - 1) | st.integers(max(0, below - 3), below - 1)
    # Each where it alone begins, so no two at one LSN.
    at = draw(st.sets(lsns, max_size=count))
    cited = draw(_cited_in_force(sorted(at)))
    drawn = {
        fact.check: Recorded(lsn, fact, context=cites)
        for lsn, cites in cited.items()
        for fact in [CheckDefined.of(draw(_STORED), draw(_I64))]
    }
    event(f"a snapshot with {len(drawn) if len(drawn) < 2 else 'several'} definitions")
    if any(one.context for one in drawn.values()):
        event("a snapshot with a definition that replaced one")
    return dict(sorted(drawn.items()))


def _cited(lsn: int) -> st.SearchStrategy[tuple[int, ...]]:
    """What a definition at `lsn` cites: nothing, or one LSN before its own."""
    if lsn < 1:
        return st.just(())
    earlier = st.sampled_from([0, lsn - 1]) | st.integers(0, lsn - 1)
    return st.just(()) | st.tuples(earlier)


@st.composite
def _cited_in_force(draw: st.DrawFn, lsns: Sequence[int]) -> dict[int, tuple[int, ...]]:
    """What the definitions in force at these LSNs cite: each nothing, or one LSN before its
    own, that none of them is at and no other cites."""
    taken = set(lsns)
    cited: dict[int, tuple[int, ...]] = {}
    for lsn in lsns:
        cites = draw(_cited(lsn))
        cited[lsn] = () if taken.intersection(cites) else cites
        taken.update(cites)
    return cited


@st.composite
def _newest_ends(draw: st.DrawFn, below: int, definitions: Collection[Recorded]) -> int:
    """The newest end in a snapshot at LSN `below` that holds these definitions."""
    taken = {lsn for one in definitions for lsn in (one.lsn, *one.context)}
    if below >= 2 and draw(st.booleans()):
        end = draw(st.sampled_from([1, below - 1]) | st.integers(1, below - 1))
        if end not in taken:
            event("a snapshot with a newest end")
            return end
    event("a snapshot of no removal")
    return 0


@st.composite
def _alerts_of(
    draw: st.DrawFn, definitions: Collection[Recorded[CheckDefined]], end: int
) -> tuple[tuple[str, Labels, int, Alert.State], ...]:
    """What was decided last of alerts of these definitions, each at its definition's LSN or
    after it, and before the snapshot's, `end`."""
    since = {definition.event.identity: definition.lsn for definition in definitions}
    if not since:
        return ()
    keys = draw(
        st.lists(
            st.tuples(st.sampled_from(sorted(since)), _LABELS),
            max_size=4,
            unique_by=lambda key: (key[0], key[1].pairs),
        )
    )
    event(f"a snapshot with {len(keys) if len(keys) < 2 else 'several'} alerts")

    def _row(identity: str, group: Labels) -> tuple[str, Labels, int, Alert.State]:
        lsn = draw(st.just(since[identity]) | st.integers(since[identity], end - 1))
        if lsn == since[identity]:
            event("a snapshot with an alert at its definition")
        return identity, group, lsn, draw(_ALERT_STATES)

    return tuple(_row(*key) for key in sorted(keys, key=lambda key: (key[0], key[1].pairs)))


@st.composite
def _snapshots(draw: st.DrawFn) -> Snapshot:
    lsn = draw(_I64)
    definitions = draw(_definitions_in_force(lsn))
    # A section is of a check in force. One in force may have none: a quarantined check.
    in_force = [definition.event.identity for definition in definitions.values()]
    sections = draw(st.sets(st.sampled_from(in_force))) if in_force else set()
    last_timestamps = {SeriesId(s): draw(_U64) for s in draw(st.sets(_U64, max_size=4))}
    return Snapshot(
        lsn,
        {i: draw(st.binary(max_size=12)) for i in sorted(sections)},
        draw(_owed(lsn)),
        OpenAlertsState(draw(_alerts_of(definitions.values(), lsn))),
        last_timestamps,
        draw(st.none() | _SCRAPERS_CONFIGS),
        draw(st.dictionaries(_TEXT, st.tuples(_TEXT, _U64), max_size=3)),
        draw(_problems(lsn)),
        draw(_newest_samples(last_timestamps, lsn)),
        draw(_manifests(lsn)),
        definitions,
        draw(_newest_ends(lsn, definitions.values())),
    )


def _value_bits(snapshot: Snapshot) -> tuple[Snapshot, dict[SeriesId, tuple[int, bytes, int]]]:
    """The snapshot without its newest samples, and those with each value as its
    bits: NaN != NaN."""
    return dataclasses.replace(snapshot, newest_samples={}), {
        series_id: (sample.timestamp, struct.pack("<d", sample.value), lsn)
        for series_id, (sample, lsn) in snapshot.newest_samples.items()
    }


# Always run, whatever the profile draws: a `.col` beside a `.seg` in the
# manifest (about 8% of drawn examples hold a `.col`), and a newest sample
# whose value is a NaN with a payload (its bits must survive, NaN != NaN).
_HELD_NAN = Sample(100, _float_of(0x7FF0000000000002))
_BOTH_FORMS = (
    ManifestEntry(
        0,
        1000,
        bytes(range(32)),
        compacted=False,
        physical_hash=None,
        newest_timestamp=None,
        size=1000,
    ),
    ManifestEntry(
        1000,
        4096,
        bytes(32),
        compacted=True,
        physical_hash=bytes(range(32)),
        newest_timestamp=2**64 - 1,
        size=77,
    ),
)


@given(_snapshots())
@example(
    Snapshot(
        4096,
        {},
        (),
        OpenAlertsState(()),
        {SeriesId(3): 100},
        newest_samples={SeriesId(3): (_HELD_NAN, 40)},
        manifest=_BOTH_FORMS,
    )
)
def test_a_valid_snapshot_round_trips(snapshot: Snapshot) -> None:
    payloads = snapshot_codec.encode(snapshot)
    assert all(0 < len(p) <= MAX_PAYLOAD_SIZE for p in payloads)
    assert _value_bits(snapshot_codec.decode(payloads)) == _value_bits(snapshot)


@given(_snapshots(), st.data())
def test_a_snapshot_with_an_alert_of_no_definition_in_force_is_refused(
    snapshot: Snapshot, data: st.DataObject
) -> None:
    """A sound snapshot, and one row more: of a check that is not in force, of another version of
    one that is, or decided before the definition of one."""
    since = {one.event.identity: one.lsn for one in snapshot.definitions.values()}
    late = [identity for identity, lsn in since.items() if lsn > -(2**63)]
    how = data.draw(st.sampled_from(["another", "a version", "before"]), label="how")
    if how == "before" and late:
        identity = data.draw(st.sampled_from(late), label="of")
        below = st.just(since[identity] - 1) | st.integers(-(2**63), since[identity] - 1)
        lsn = data.draw(below, label="lsn")
    else:
        names = [one.event.check for one in snapshot.definitions.values()]
        name = data.draw(st.sampled_from(names) if names and how == "a version" else _TEXT)
        identity = f"{name}@{data.draw(st.sampled_from(['0' * 16, 'f' * 16]))}"
        assume(identity not in since)
        lsn = data.draw(_I64, label="lsn")
    event(f"an alert of no definition in force: {how}, {len(since) and 'some'} in force")
    row = identity, data.draw(_LABELS, label="group"), lsn, data.draw(_ALERT_STATES, label="state")
    rows = {(one[0], one[1].pairs): one for one in (*snapshot.open_alerts.decided, row)}
    alerts = OpenAlertsState(tuple(one for _, one in sorted(rows.items(), key=lambda one: one[0])))
    with pytest.raises(ValueError, match=re.escape(identity)):
        snapshot_codec.encode(dataclasses.replace(snapshot, open_alerts=alerts))


# Two checks in force, defined at 500 and at 502, in a snapshot at 1000.
_IN_FORCE = {UP_IDENTITY: 500, NEW_IDENTITY: 502}
_IN_FORCE_SECTION = definitions_section.section(
    *(
        definitions_section.item(_IN_FORCE[identity], bundle_bytes.stored_of(definition, 0))
        for identity, definition in ((NEW_IDENTITY, NEW), (UP_IDENTITY, UP))
    )
)


@st.composite
def _alerts_section(draw: st.DrawFn) -> tuple[list[tuple[str, str, int, int]], str]:
    """The rows of a section, mostly sound, each an identity, the host of its group, an LSN and
    the code of a state; and what is done to the bytes."""
    near = st.sampled_from([499, 500, 501, 502, 503, 999, 1_000, 1_001]) | _I64
    rows = draw(
        st.lists(
            st.tuples(
                st.sampled_from(
                    [UP_IDENTITY] * 3 + [NEW_IDENTITY] * 3 + [UP_07_IDENTITY, "", "up"]
                ),
                st.sampled_from("ab"),
                st.just(600) | st.just(600) | near,
                st.sampled_from([0, 2, 0, 2, 0, 2, 1, 3, 255]),
            ),
            max_size=4,
        )
    )
    if draw(st.sampled_from([True, True, True, False])):
        rows = sorted({row[:2]: row for row in rows}.values())
    return rows, draw(st.sampled_from(["left"] * 5 + ["a row more said", "a row less said", "cut"]))


@given(_alerts_section())
def test_an_alerts_section_is_read_just_if_each_is_of_a_definition_in_force(
    drawn: tuple[list[tuple[str, str, int, int]], str],
) -> None:
    rows, how = drawn
    keys = [row[:2] for row in rows]
    sound = {
        "of no definition in force": all(row[0] in _IN_FORCE for row in rows),
        "before its definition": all(row[2] >= _IN_FORCE.get(row[0], row[2]) for row in rows),
        "after the snapshot": all(row[2] < 1_000 for row in rows),
        "in no state": all(row[3] in (0, 2) for row in rows),
        "out of order": all(a < b for a, b in itertools.pairwise(keys)),
        f"with {how}": how == "left" or (how == "cut" and not rows),
    }
    data = b"".join(
        struct.pack("<H", len(identity))
        + identity.encode()
        + struct.pack("<IH4sH1s", 1, 4, b"host", 1, host.encode())
        + struct.pack("<qB", lsn, state)
        for identity, host, lsn, state in rows
    )
    said = len(rows) + {"a row more said": 1, "a row less said": -1}.get(how, 0)
    assume(said >= 0)
    section = struct.pack("<I", said) + (data[:-1] if how == "cut" else data)
    body = (
        struct.pack("<q", 1_000) + bytes(4 * 2) + section + bytes(4 + 1 + 4 * 3) + _IN_FORCE_SECTION
    )
    payloads = definitions_section.sealed(body)
    if not all(sound.values()):
        faults = [fault for fault, held in sound.items() if not held]
        event(f"an alerts section refused: {faults[0] if len(faults) == 1 else 'several'}")
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode(payloads)
        return
    event(f"an alerts section of {len(rows) if len(rows) < 2 else 'several'}")
    snapshot = snapshot_codec.decode(payloads)
    states = {0: Alert.State.OK, 2: Alert.State.FIRING}
    assert snapshot.open_alerts.decided == tuple(
        (identity, Labels.of({"host": host}), lsn, states[state])
        for identity, host, lsn, state in rows
    )
    assert snapshot_codec.encode(snapshot) == payloads


def _decodes_exactly_or_is_corruption(payloads: Sequence[bytes]) -> None:
    try:
        snapshot = snapshot_codec.decode(payloads)
    except WALCorrupted:
        return
    assert snapshot_codec.encode(snapshot) == list(payloads)


@given(st.lists(st.binary(max_size=64), max_size=3))
def test_any_snapshot_payloads_decode_exactly_or_are_corruption(payloads: list[bytes]) -> None:
    _decodes_exactly_or_is_corruption(payloads)


@st.composite
def _manifest_shaped(draw: st.DrawFn) -> bytes:
    """Bytes in a manifest's shape: a COUNT, then entries whose fields are
    drawn near what the encoder writes (forms and flags 0..2, a size of
    END - START or near it, zero or other hashes), so the decoder's checks
    are reached, not only its first length check."""
    count = draw(st.integers(0, 3))
    entries = []
    for _ in range(draw(st.integers(0, 3))):
        start = draw(st.integers(0, 50))
        end = draw(st.integers(0, 60))
        size = draw(st.sampled_from([end - start, end - start + 1, 0, 1]))
        entries.append(
            struct.pack(
                "<QQ32sB32sBQQ",
                start,
                end,
                draw(_HASHES),
                draw(st.integers(0, 2)),
                draw(st.just(bytes(32)) | _HASHES),
                draw(st.integers(0, 2)),
                draw(st.sampled_from([0, 1, 2**64 - 1])),
                max(size, 0),
            )
        )
    extra = draw(st.sampled_from([b"", b"x"]))
    return struct.pack("<I", count) + b"".join(entries) + extra


def _manifest_decodes_exactly_or_is_corruption(data: bytes) -> None:
    try:
        entries = snapshot_codec.decode_manifest(data)
    except WALCorrupted:
        return
    assert snapshot_codec.encode_manifest(entries) == data


@given(st.binary(max_size=220) | _manifest_shaped())
def test_any_bytes_as_a_manifest_decode_exactly_or_are_corruption(data: bytes) -> None:
    _manifest_decodes_exactly_or_is_corruption(data)


@given(_manifests(2**63 - 1), st.data())
def test_a_damaged_manifest_decodes_exactly_or_is_corruption(
    entries: tuple[ManifestEntry, ...], data: st.DataObject
) -> None:
    raw = bytearray(snapshot_codec.encode_manifest(entries))
    assert snapshot_codec.decode_manifest(bytes(raw)) == entries
    how = data.draw(st.sampled_from(["flip", "cut", "append"]), label="how")
    if how == "flip":
        raw[data.draw(st.integers(0, len(raw) - 1), label="at")] ^= data.draw(
            st.integers(1, 255), label="xor"
        )
    elif how == "cut":
        del raw[data.draw(st.integers(0, len(raw) - 1), label="cut at") :]
    else:
        raw += data.draw(st.binary(min_size=1, max_size=4), label="extra")
    _manifest_decodes_exactly_or_is_corruption(bytes(raw))


_HEAD = struct.Struct("<BQI")  # VERSION|BODY_LENGTH|BODY_CRC32, see snapshot_codec


@given(_snapshots(), st.data())
def test_damaged_snapshot_decodes_exactly_or_is_corruption(
    snapshot: Snapshot, data: st.DataObject
) -> None:
    # Damage a real encoding: a flipped byte, a cut, or bytes added at the
    # end. A flip in the body is sealed again (length and CRC32 recomputed),
    # as if the damage had happened before the checksum was taken: otherwise
    # the CRC refuses it at once and fuzzing never reaches the sections'
    # decoders, which must refuse it on their own.
    raw = bytearray(b"".join(snapshot_codec.encode(snapshot)))
    how = data.draw(st.sampled_from(["flip", "cut", "append"]), label="how")
    if how == "flip":
        raw[data.draw(st.integers(0, len(raw) - 1), label="at")] ^= data.draw(
            st.integers(1, 255), label="xor"
        )
        if data.draw(st.booleans(), label="reseal"):
            version, _, _ = _HEAD.unpack_from(raw)
            body = bytes(raw[_HEAD.size :])
            raw[: _HEAD.size] = _HEAD.pack(version, len(body), zlib.crc32(body))
    elif how == "cut":
        del raw[data.draw(st.integers(0, len(raw) - 1), label="cut at") :]
    else:
        raw += data.draw(st.binary(min_size=1, max_size=4), label="extra")
    _decodes_exactly_or_is_corruption([bytes(raw)] if raw else [])


def _empty_but(*owed: Notification) -> Snapshot:
    return Snapshot(2**62, {}, owed, OpenAlertsState(()), {})


@st.composite
def _owed_section(draw: st.DrawFn) -> tuple[int, bytes, bool]:
    """A snapshot's LSN, and the bytes of what it owes as a decoder may meet them: whole
    notifications near that LSN, in any order, one maybe twice, their count maybe wrong,
    then maybe a byte flipped or the section cut. And whether they may be read at all."""
    lsn = draw(st.integers(1, 6))
    drawn = draw(st.lists(st.tuples(_ALERTS | _CHECK_CLOSINGS, st.integers(0, lsn)), max_size=3))
    owed = [dataclasses.replace(one, lsn=at) for one, at in drawn]
    if owed and draw(st.integers(0, 4)) == 0:
        owed.append(draw(st.sampled_from(owed)))
    if draw(st.booleans()):
        owed.sort(key=lambda one: NotificationName.of(one).order)
    # One notification's bytes: what an otherwise empty snapshot has between its count of
    # owed ones and the five sections after them.
    head, tail = _HEAD.size + 8 + 4 * 5, 1 + 4 * 4
    encoded = [b"".join(snapshot_codec.encode(_empty_but(one)))[head:-tail] for one in owed]
    count = draw(st.just(len(owed)) | st.sampled_from([len(owed) + 1, 2**32 - 1]))
    data = bytearray(struct.pack("<I", count) + b"".join(encoded))
    match draw(st.integers(0, 9)):
        case 0:
            data[draw(st.integers(0, len(data) - 1))] ^= draw(st.integers(1, 255))
        case 1:
            del data[draw(st.integers(0, len(data) - 1)) :]
        case 2 | 3 | 4 if owed and isinstance(owed[-1], CheckClosing):  # its LSN is its last field
            data[-8:] = struct.pack("<Q", draw(st.sampled_from([2**63, 2**64 - 1])))
        case 2 | 3 if owed and isinstance(last := owed[-1], AlertTransition):
            # Its cause as the code that a definition had: always refused.
            whole = encoded[-1]
            data[-len(whole) :] = b"\x00" + _with_cause_1(
                whole[1:], [last.check, last.version, last.group]
            )
            return lsn, bytes(data), False
        case _:
            pass  # left whole
    return lsn, bytes(data), True


@given(_owed_section())
def test_any_owed_section_decodes_exactly_or_is_corruption(
    section: tuple[int, bytes, bool],
) -> None:
    lsn, owed, readable = section
    # No checks, times or alerts before it; no scrapers' config, leaders, problems,
    # manifest, newest end or definitions after it.
    body = struct.pack("<q", lsn) + bytes(4 * 3) + owed + bytes(1 + 4 * 3 + 8 + 4)
    raw = _HEAD.pack(definitions_section.VERSION, len(body), zlib.crc32(body)) + body
    try:
        snapshot = snapshot_codec.decode([raw])
    except WALCorrupted:
        event(f"an owed section refused{'' if readable else ', cause 1'}")
        return
    assert readable
    event(f"an owed section of {len(snapshot.owed)}")
    assert snapshot_codec.encode(snapshot) == [raw]
    orders = [NotificationName.of(one).order for one in snapshot.owed]
    assert orders == sorted(set(orders))
    assert all(0 <= one.lsn < lsn for one in snapshot.owed)


_FAULTS_OF_A_SECTION = [
    "none",
    "count",
    "length",
    "order",
    "one twice",
    "two at one LSN",
    "another version",
    "too late",
    "a payload's own",
    "cites a later one",
    "cites one in force",
    "cites the newest end",
    "two cite one",
    "newest end too late",
    "newest end a definition",
    "flip",
    "cut",
    "bytes after",
]


def _name_in(definition: bytes) -> str:
    name: str = json.loads(definition)["name"]
    return name


@st.composite
def _definitions_sections(draw: st.DrawFn) -> tuple[str, bytes, int]:
    """What was done, a definitions section after it, its newest end first, and the snapshot's
    LSN."""
    how = draw(st.sampled_from(_FAULTS_OF_A_SECTION))
    # What these cite is of an LSN below all of theirs.
    cites_wrong = how in ("cites one in force", "cites the newest end", "two cite one")
    lsn = draw(
        st.sampled_from([256, 4096, 2**63 - 1] if cites_wrong else [4, 256, 4096, 2**63 - 1])
    )
    least = (
        2
        if how in ("order", "one twice", "two at one LSN", "cites one in force", "two cite one")
        else 0
        if how in ("none", "count")
        else 1
    )
    stored = draw(st.lists(_STORED, min_size=least, max_size=3, unique_by=_name_in))
    stored.sort(key=_name_in)
    lsns = draw(
        st.lists(
            st.integers(2 if cites_wrong else 0, lsn - 1),
            min_size=len(stored),
            max_size=len(stored),
            unique=True,
        )
    )
    replaced = draw(_cited_in_force(lsns))
    entries = [
        (at, bundle_bytes.stored_of(one, draw(_I64), *replaced[at]))
        for at, one in zip(lsns, stored, strict=True)
    ]
    taken = {*lsns, *(one for cites in replaced.values() for one in cites)}
    ends = [0, *(one for one in (1, lsn - 1, draw(st.integers(1, lsn - 1))) if one not in taken)]
    newest_end = draw(st.sampled_from(ends))
    at = draw(st.integers(0, max(0, len(entries) - 1)))
    match how:
        case "order":
            entries = draw(st.permutations(entries))
        case "one twice":
            entries.insert(at, entries[at])
        case "another version":
            # Of the name before it, a record of its own: only one can be in force.
            other = json.dumps(json.loads(stored[at]) | {"semantics": 7}, separators=(",", ":"))
            free = next(one for one in itertools.count() if one not in lsns)
            entries.insert(at + 1, (free, bundle_bytes.stored_of(other.encode(), 0)))
        case "two at one LSN":
            entries[at] = (entries[at - 1][0], entries[at][1])
        case "too late":
            entries[at] = (draw(st.sampled_from([lsn, lsn + 1, 2**64 - 1])), entries[at][1])
        case "a payload's own":
            entries[at] = (entries[at][0], draw(_stored_definitions())[1])
        case "cites a later one":
            own = entries[at][0]
            cited = draw(st.sampled_from([own, own + 1, 2**64 - 1]))
            entries[at] = (own, bundle_bytes.stored_of(stored[at], 0, cited))
        case "cites one in force":
            own = max(lsns)
            in_force = draw(st.sampled_from([one for one in lsns if one != own]))
            at = lsns.index(own)
            entries[at] = (own, bundle_bytes.stored_of(stored[at], 0, in_force))
        case "cites the newest end":
            newest_end = draw(st.sampled_from([1, min(lsns) - 1]))
            entries[at] = (lsns[at], bundle_bytes.stored_of(stored[at], 0, newest_end))
        case "two cite one":
            shared = draw(st.sampled_from([0, 1, min(lsns) - 1]))
            both = draw(st.permutations(range(len(lsns))))[:2]
            for at in both:
                entries[at] = (lsns[at], bundle_bytes.stored_of(stored[at], 0, shared))
        case "newest end too late":
            newest_end = draw(st.sampled_from([lsn, lsn + 1, 2**64 - 1]))
        case "newest end a definition":
            newest_end = entries[at][0]
        case _:
            pass
    items = [definitions_section.item(*entry) for entry in entries]
    if how == "length":
        said = len(entries[at][1]) + draw(st.sampled_from([-1, 1, 12, -11]) | st.integers(1, 2**30))
        items[at] = definitions_section.item(*entries[at], length=said)
    count = draw(st.sampled_from([0, len(items) + 1, 2**32 - 1])) if how == "count" else len(items)
    data = bytearray(definitions_section.section(*items, count=count, newest_end=newest_end))
    if how == "flip":
        data[draw(st.integers(0, len(data) - 1))] ^= 1 << draw(st.integers(0, 7))
    elif how == "cut":
        del data[draw(st.integers(0, len(data) - 1)) :]
    elif how == "bytes after":
        data += draw(st.binary(min_size=1, max_size=20))
    return how, bytes(data), lsn


@settings(max_examples=examples(500))
@given(_definitions_sections())
def test_any_definitions_section_decodes_exactly_or_is_corruption(
    drawn: tuple[str, bytes, int],
) -> None:
    how, data, lsn = drawn
    payloads = definitions_section.sealed(definitions_section.body(data, lsn))
    told = definitions_section.told_by(data, lsn)
    found = {} if told is None else told.definitions
    size = "refused" if told is None else f"read, {len(found) if len(found) < 2 else 'several'}"
    event(f"a definitions section, {how}: {size}")
    if told is None:
        with pytest.raises(WALCorrupted):
            snapshot_codec.decode(payloads)
        return
    snapshot = snapshot_codec.decode(payloads)
    if told.newest_end:
        event("a definitions section read, with a newest end")
    if any(cited for *_, cited in found.values()):
        event("a definitions section read, with a definition that replaced one")
    assert snapshot_codec.encode(snapshot) == payloads
    assert snapshot.newest_end == told.newest_end
    assert {
        name: (entry.lsn, entry.event.at, entry.event.definition, entry.context)
        for name, entry in snapshot.definitions.items()
    } == found


# --- segment headers, the catalog header, a segment's frame (docs/adr/0027) ---


@given(st.binary(max_size=80) | st.binary(min_size=56, max_size=56), _RECORD_TYPES)
def test_any_segment_header_decodes_exactly_or_is_corruption(payload: bytes, rtype: int) -> None:
    try:
        header = decode_segment_header(rtype, payload)
    except WALCorrupted:
        return
    assert rtype == RecordType.SEGMENT_HEADER
    assert encode_segment_header(header) == payload


@given(st.binary(max_size=40) | st.binary(min_size=24, max_size=24), _RECORD_TYPES)
def test_any_catalog_header_decodes_exactly_or_is_corruption(payload: bytes, rtype: int) -> None:
    try:
        header = decode_catalog_header(rtype, payload)
    except WALCorrupted:
        return
    assert rtype == RecordType.CATALOG_HEADER
    assert isinstance(header, CatalogHeader)
    assert encode_catalog_header(header) == payload


@given(st.binary(max_size=48) | st.binary(min_size=36, max_size=36), _RECORD_TYPES)
def test_any_catalog_end_decodes_exactly_or_is_corruption(payload: bytes, rtype: int) -> None:
    try:
        count, digest = decode_catalog_end(rtype, payload)
    except WALCorrupted:
        return
    assert rtype == RecordType.CATALOG_END
    assert encode_catalog_end(count, digest) == payload


_HEADER_PAYLOAD = encode_segment_header(SegmentHeader(bytes(16), 0, bytes(32)))
_FRAME_RECORDS = st.lists(
    st.one_of(
        st.just((RecordType.SEGMENT_HEADER, _HEADER_PAYLOAD)),
        st.tuples(st.sampled_from(list(RecordType)) | st.integers(0, 255), st.binary(max_size=3)),
        st.just((RecordType.SNAPSHOT, b"s")),
        st.just((RecordType.SNAPSHOT_END, b"")),
        st.just((RecordType.EVENTS, b"e")),
    ),
    max_size=8,
)


@given(_FRAME_RECORDS)
def test_any_segment_frames_exactly_or_is_corruption(records: list[tuple[int, bytes]]) -> None:
    """A segment's records: header, snapshot records, end, then no framing record.

    Either WALCorrupted, or what was read is exactly the records: an
    incomplete head is a prefix of a valid one; a complete one gives the
    header, the snapshot's payloads and the rest unchanged. The hash is of
    every record read, LSN|TYPE|LENGTH|payload each.
    """
    framed = [(lsn, rtype, payload) for lsn, (rtype, payload) in enumerate(records)]
    reader = SegmentReader(framed)
    try:
        complete = reader.read_head()
        rest = list(reader.rest()) if complete else []
    except WALCorrupted:
        return
    expected = hashlib.sha256()
    if not complete:
        # Ended early: nothing at all, or a header and snapshot records only.
        assert reader.snapshot is None
        assert all(r == RecordType.SNAPSHOT for r, _ in records[1:])
        assert not records or records[0] == (RecordType.SEGMENT_HEADER, _HEADER_PAYLOAD)
    else:
        assert reader.header is not None
        assert reader.snapshot is not None
        head = [
            (RecordType.SEGMENT_HEADER, encode_segment_header(reader.header)),
            *((RecordType.SNAPSHOT, p) for p in reader.snapshot),
            (RecordType.SNAPSHOT_END, b""),
        ]
        assert [*head, *((r, p) for _, r, p in rest)] == records
        assert all(r not in FRAMING for _, r, _ in rest)
        assert reader.events_start == len(head) - 1 + HEADER_SIZE
    for lsn, rtype, payload in framed:
        expected.update(struct.pack("<QBI", lsn, rtype, len(payload)) + payload)
    assert reader.hash.digest() == expected.digest()


# --- the audit log (docs/adr/0031) -------------------------------------------------

_AUDIT_KINDS = st.sampled_from(list(AuditKind)) | st.integers(0, 255)
_NOTES = st.text(max_size=6)
_TRANSITIONS = st.one_of(
    st.builds(
        TransitionEntry,
        _U64,
        _TEXT,
        _TEXT,
        _LABELS,
        st.just(Alert.State.OK),
        st.just(Alert.State.FIRING),
        _U64,
        st.just(Cause.SAMPLE),
        st.builds(DecidingSample, _LABELS, st.floats(allow_nan=False)),
        st.none(),
    ),
    st.builds(
        TransitionEntry,
        _U64,
        _TEXT,
        _TEXT,
        _LABELS,
        st.just(Alert.State.FIRING),
        st.just(Alert.State.OK),
        _U64,
        st.just(Cause.SERIES_DROPPED),
        st.none(),
        st.builds(DropCause, st.just(DropReason.TTL), st.just(""), _LABELS)
        | st.builds(DropCause, st.just(DropReason.OPERATOR), _NOTES, _LABELS),
    ),
)
_AUDIT_ENTRIES = st.one_of(
    _TRANSITIONS,
    st.builds(CheckRemovedEntry, _U64, _TEXT, _TEXT, _I64),
    st.builds(
        OperatorDropEntry, _U64, _I64, _NOTES, st.lists(_LABELS, min_size=1, max_size=3).map(tuple)
    ),
    st.tuples(_U64, _I64, st.integers(0, 2**63), st.integers(1, 5), st.integers(0, 5)).map(
        lambda t: TTLDropEntry(
            t[0],
            t[1],
            1 if t[4] == 0 else max(2, min(t[3], t[4] + 1)),
            SeriesId(t[2]),
            SeriesId(t[2] + t[4]),
        )
    ),
    st.builds(
        RetentionEntry,
        _U64,
        st.tuples(st.integers(0, 2**32), st.integers(1, 2**32), _TEXT, _I64).map(
            lambda t: RetentionForced(t[0], t[0] + t[1], t[2], t[3])
        ),
    ),
    st.builds(
        SegmentCompactedEntry,
        _U64,
        st.tuples(
            st.integers(0, 2**32),
            st.integers(1, 2**32),
            st.binary(min_size=32, max_size=32),
            st.integers(1, 2**40),
        ).map(lambda t: SegmentCompacted(t[0], t[0] + t[1], t[2], t[3])),
    ),
    st.builds(
        DeliveredEntry,
        _U64,
        st.lists(_DELIVERIES, min_size=1, max_size=2).map(lambda told: Delivered(tuple(told))),
    ),
    st.builds(
        ScrapingLeaderEntry,
        _U64,
        _LEADER_CHANGES,
        st.builds(DecidingSample, _LABELS, st.floats(allow_nan=False)),
    ),
    st.builds(
        ScrapersConfigEntry,
        _U64,
        st.builds(ScrapersConfigApplied, st.none() | _SCRAPERS_CONFIGS, _I64),
    ),
    st.builds(
        CheckQuarantinedEntry,
        _U64,
        st.tuples(
            st.text(max_size=8),
            _U64,
            st.none() | st.tuples(_PROBLEM_LABELS, _U64, st.floats(allow_nan=False)),
            _ERRORS,
            _I64,
        ).map(
            lambda t: CheckQuarantined(
                t[0], t[1], None if t[2] is None else QuarantineCause(*t[2], t[1]), t[3], t[4]
            )
        ),
    ),
    st.builds(
        DeliveryFailedEntry,
        _U64,
        st.builds(
            DeliveryFailed,
            st.text(max_size=6),
            st.text(max_size=6),
            st.none() | _PROBLEM_LABELS,
            _U64,
            _ERRORS,
            _I64,
        ),
    ),
    st.builds(DeliveryRestoredEntry, _U64, st.builds(DeliveryRestored, _I64)),
)


@given(st.lists(_AUDIT_ENTRIES, min_size=1, max_size=4))
def test_a_valid_audit_write_round_trips(entries: list[AuditEntry]) -> None:
    records = write_records(entries)
    assert all(0 < len(r) <= MAX_PAYLOAD_SIZE for r in records)
    chunks = [decode_audit_record(r) for r in records]
    assert [more for more, _ in chunks] == [True] * (len(records) - 1) + [False]
    assert decode_write(b"".join(c for _, c in chunks)) == entries


def _audit_body_decodes_exactly_or_refuses(kind: int, body: bytes) -> None:
    try:
        entry = decode_body(kind, body, _LSN)
    except WALCorrupted:
        return
    assert (kind_of(entry), encode_body(entry)) == (kind, body)


@given(_AUDIT_KINDS, st.binary(max_size=96))
def test_any_audit_body_decodes_exactly_or_is_corruption(kind: int, body: bytes) -> None:
    _audit_body_decodes_exactly_or_refuses(kind, body)


@given(_AUDIT_ENTRIES, st.data())
def test_a_damaged_audit_body_decodes_exactly_or_is_corruption(
    entry: AuditEntry, data: st.DataObject
) -> None:
    body = bytearray(encode_body(entry))
    for _ in range(data.draw(st.integers(1, 3))):
        if not body:
            break
        at = data.draw(st.integers(0, len(body) - 1))
        body[at] = data.draw(st.integers(0, 255))
    cut = data.draw(st.integers(0, len(body)))
    _audit_body_decodes_exactly_or_refuses(kind_of(entry), bytes(body[:cut]))


def _with_cause_1(body: bytes, before: Sequence[str | Labels]) -> bytes:
    """`body` with the cause of its decision as 1, the code that a definition had: the byte is
    the third after the fields `before` it, the two states being between."""
    at = 2 + sum(
        len(_str_bytes(f) if isinstance(f, str) else _labels_bytes(dict(f.pairs))) for f in before
    )
    assert body[at] in (0, 2)
    return body[:at] + b"\x01" + body[at + 1 :]


@given(st.binary(max_size=24))
def test_any_audit_record_decodes_exactly_or_is_corruption(payload: bytes) -> None:
    try:
        more, chunk = decode_audit_record(payload)
    except WALCorrupted:
        return
    assert encode_audit_record(more=more, chunk=chunk) == payload


def _audit_write_decodes_exactly_or_refuses(stream: bytes) -> None:
    try:
        entries = decode_write(stream)
    except WALCorrupted:
        return
    assert encode_write(entries) == stream


@given(st.binary(max_size=64))
def test_any_audit_write_decodes_exactly_or_is_corruption(stream: bytes) -> None:
    _audit_write_decodes_exactly_or_refuses(stream)


@given(st.lists(_AUDIT_ENTRIES, min_size=1, max_size=3), st.data())
def test_a_damaged_audit_write_decodes_exactly_or_is_corruption(
    entries: list[AuditEntry], data: st.DataObject
) -> None:
    stream = bytearray(encode_write(entries))
    for _ in range(data.draw(st.integers(1, 3))):
        at = data.draw(st.integers(0, len(stream) - 1))
        stream[at] = data.draw(st.integers(0, 255))
    _audit_write_decodes_exactly_or_refuses(bytes(stream[: data.draw(st.integers(0, len(stream)))]))


# --- the series lifecycle in the audit: PhaseEntry, kind 13 (docs/adr/0049) -------

_PHASES = dict(enumerate(["OK", "PENDING", "FIRING", "RESOLVING"]))


@st.composite
def _phase_entries(draw: st.DrawFn) -> PhaseEntry:
    """A valid PhaseEntry: any edge of the table, a sample's or a drop's, with
    the window its edge has."""
    from gregoreo.facts.domain.checks import SeriesPhase
    from gregoreo.facts.domain.checks.phases import Window

    lsn, check, version, timestamp = draw(_U64), draw(_TEXT), draw(_TEXT), draw(_U64)
    if draw(st.booleans()):
        frm, to, opens = draw(st.sampled_from(_LEGAL_PAIRS))
        count = 1 if opens else draw(st.integers(1, 2**32 - 1))
        window: Window | None = Window(draw(_U64), count)
        sample = DecidingSample(draw(_LABELS), draw(st.floats(allow_nan=False)))
        cause, drop, series = Cause.SAMPLE, None, sample.labels
    else:
        frm, to = draw(st.sampled_from([1, 2, 3])), 0
        window = None if frm == 2 else Window(draw(_U64), draw(st.integers(1, 2**32 - 1)))
        drop = draw(
            st.builds(DropCause, st.just(DropReason.TTL), st.just(""), _LABELS)
            | st.builds(DropCause, st.just(DropReason.OPERATOR), _NOTES, _LABELS)
        )
        cause, sample, series = Cause.SERIES_DROPPED, None, drop.series
    return PhaseEntry(
        lsn,
        check,
        version,
        series,
        SeriesPhase[_PHASES[frm]],
        SeriesPhase[_PHASES[to]],
        timestamp,
        window,
        cause,
        sample,
        drop,
    )


@given(st.lists(_AUDIT_ENTRIES | _phase_entries(), min_size=1, max_size=4))
def test_a_valid_write_with_phase_entries_round_trips(entries: list[AuditEntry]) -> None:
    chunks = [decode_audit_record(r) for r in write_records(entries)]
    assert decode_write(b"".join(c for _, c in chunks)) == entries


@given(_TRANSITIONS | _phase_entries())
def test_a_decision_of_the_audit_with_a_definition_as_its_cause_is_corruption(
    entry: TransitionEntry | PhaseEntry,
) -> None:
    before: list[str | Labels] = [entry.check, entry.version]
    if isinstance(entry, TransitionEntry):
        before.append(entry.group)
    body = _with_cause_1(encode_body(entry), before)
    event(f"{type(entry).__name__}, was {entry.cause.name}")
    with pytest.raises(WALCorrupted, match=r"unknown (cause|code) 1\b"):
        decode_body(kind_of(entry), body, _LSN)


@given(_phase_entries(), st.data())
def test_a_damaged_phase_entry_body_decodes_exactly_or_is_corruption(
    entry: PhaseEntry, data: st.DataObject
) -> None:
    body = bytearray(encode_body(entry))
    for _ in range(data.draw(st.integers(1, 3))):
        at = data.draw(st.integers(0, len(body) - 1))
        body[at] = data.draw(st.integers(0, 255))
    cut = data.draw(st.integers(0, len(body)))
    _audit_body_decodes_exactly_or_refuses(kind_of(entry), bytes(body[:cut]))


# Built field by field, then (mostly) one field damaged, each damage rare
# (see _rarely): which way a decoder that accepts too much shows.
_PHASE_DAMAGE = [
    "phase pair",
    "cause",
    "cause 1",
    "has window 2",
    "window missing",
    "window where none",
    "since without window",
    "count without window",
    "count 0",
    "count 2 opened",
    "NaN value",
    "TTL note",
    "reason unknown",
    "check not UTF-8",
    "labels raw",
]
# The damage no entry the encoder writes can hold; the others may draw a
# legal value again (a pair, a cause whose tail happens to read, labels).
_PHASE_ALWAYS_REFUSED = frozenset(_PHASE_DAMAGE) - {"phase pair", "cause", "labels raw"}
# (from, to, cause, opens a window): every row of the table, as codes.
_PHASE_ROWS = [(f, t, 0, o) for f, t, o in _LEGAL_PAIRS] + [(1, 0, 2, False), (2, 0, 2, False), (3, 0, 2, False)]  # fmt: skip
_NANS = [float("nan"), struct.unpack("<d", struct.pack("<Q", 0x7FF0000000000002))[0]]


@st.composite
def _phase_body(draw: st.DrawFn) -> tuple[bytes, str]:
    """(body, the damage done): a PhaseEntry's body built by hand."""
    frm, to, cause, opens = draw(st.sampled_from(_PHASE_ROWS))
    f: dict[str, Any] = dict(
        frm=frm, to=to, cause=cause, check=_str_bytes(draw(st.text(max_size=3)))
    )
    f["has_window"] = 0 if (cause, frm) == (2, 2) else 1
    f["since"] = draw(st.sampled_from([0, 15, 2**64 - 1])) if f["has_window"] else 0
    f["count"] = 0 if not f["has_window"] else 1 if opens else draw(st.sampled_from([1, 2, 2**32 - 1]))  # fmt: skip
    f["labels"], f["value"] = _labels_bytes(draw(_GROUPS)), draw(st.floats(allow_nan=False))
    f["reason"] = draw(st.sampled_from([0, 1]))
    f["note"] = "" if f["reason"] == 0 else draw(st.text(max_size=3))
    how = draw(st.sampled_from(["none", *_PHASE_DAMAGE]))
    applies = {
        "window missing": f["has_window"] == 1,
        "window where none": f["has_window"] == 0,
        "since without window": f["has_window"] == 0,
        "count without window": f["has_window"] == 0,
        "count 0": f["has_window"] == 1,
        "count 2 opened": opens,
        "NaN value": cause == 0,
        "TTL note": cause == 2,
        "reason unknown": cause == 2,
    }
    if not applies.get(how, True):
        how = "none"
    match how:
        case "phase pair":
            f["frm"], f["to"] = draw(st.integers(0, 4)), draw(st.integers(0, 4))
        case "cause":
            f["cause"] = draw(st.integers(0, 3))
        case "cause 1":  # the code that a definition had
            f["cause"] = 1
        case "has window 2":
            f["has_window"] = 2
        case "window missing":
            f.update(has_window=0, since=0, count=0)
        case "window where none":
            f.update(has_window=1, since=15, count=1)
        case "since without window":
            f["since"] = draw(st.sampled_from([1, 2**64 - 1]))
        case "count without window":
            f["count"] = draw(st.sampled_from([1, 2**32 - 1]))
        case "count 0":
            f["count"] = 0
        case "count 2 opened":
            f["count"] = 2
        case "NaN value":
            f["value"] = draw(st.sampled_from(_NANS))
        case "TTL note":
            f.update(reason=0, note=draw(st.text(min_size=1, max_size=3)))
        case "reason unknown":
            f["reason"] = draw(st.integers(2, 255))
        case "check not UTF-8":
            f["check"] = b"\x01\x00\xff"
        case "labels raw":
            f["labels"] = _raw_labels(draw)
        case _:
            pass  # "none", or a damage that does not apply
    event(f"phase damage: {how}")
    event(f"phase row: {frm}->{to} cause {cause}")
    body = (
        f["check"]
        + _str_bytes("0123456789abcdef")
        + struct.pack("<BBBBQQI", f["frm"], f["to"], f["cause"], f["has_window"], 70_000, f["since"], f["count"])
    )  # fmt: skip
    if cause == 0:
        body += f["labels"] + struct.pack("<d", f["value"])
    else:
        body += bytes([f["reason"]]) + _str_bytes(f["note"]) + f["labels"]
    damaged = _cut_or_tail(draw, body)
    return damaged, how if damaged == body else "cut or tail"


@settings(max_examples=examples(300))
@given(_phase_body())
def test_phase_shaped_body_decodes_exactly_or_is_corruption(drawn: tuple[bytes, str]) -> None:
    body, how = drawn
    try:
        entry = decode_body(AuditKind.SERIES_PHASE_CHANGED, body, _LSN)
    except WALCorrupted:
        event("refused")
        assert how != "none"  # a body built as the layout says is read
        return
    event("accepted")
    # Judged by the damage done, not only by the encoder: an encoder and a
    # decoder that share one wrong rule would still agree with each other.
    assert how not in _PHASE_ALWAYS_REFUSED
    assert (kind_of(entry), encode_body(entry)) == (AuditKind.SERIES_PHASE_CHANGED, body)


@given(st.binary(max_size=24) | st.binary(min_size=16, max_size=16), _RECORD_TYPES)
def test_any_audit_header_decodes_exactly_or_is_corruption(payload: bytes, rtype: int) -> None:
    try:
        log_id = decode_audit_header(rtype, payload)
    except WALCorrupted:
        return
    assert (rtype, encode_audit_header(log_id)) == (RecordType.AUDIT_HEADER, payload)


@given(block=st.binary(max_size=64), limit=st.integers(0, 4096))
def test_any_snappy_block_decodes_or_is_refused(block: bytes, limit: int) -> None:
    # Nothing but bytes within the limit or a SnappyError: the body is the network's.
    try:
        out = snappy.decompress(block, limit)
    except snappy.SnappyError:
        return
    assert len(out) <= limit


_WRITE_SERIES = st.builds(
    TimeSeries,
    labels=st.lists(st.tuples(st.text(max_size=8), st.text(max_size=8)), max_size=3).map(tuple),
    samples=st.lists(st.tuples(st.integers(-(2**63), 2**63 - 1), st.floats()), max_size=3).map(
        tuple
    ),
    histograms=st.integers(0, 2),
)


@given(data=st.binary(max_size=256))
def test_any_write_request_decodes_or_is_refused(data: bytes) -> None:
    # A list of series or a ProtobufError: the body is the network's.
    try:
        series = codec.decode(data)
    except codec.ProtobufError:
        return
    assert isinstance(series, list)


@given(series=st.lists(_WRITE_SERIES, max_size=3), data=st.data())
def test_a_damaged_write_request_decodes_or_is_refused(
    series: list[TimeSeries], data: st.DataObject
) -> None:
    # Random bytes rarely get past the first tag; damage to a valid body reaches the nested parsers.
    body = bytearray(encode_write_request(series, snappy=False))
    if body:
        for _ in range(data.draw(st.integers(1, 3))):
            body[data.draw(st.integers(0, len(body) - 1))] = data.draw(st.integers(0, 255))
        del body[data.draw(st.integers(0, len(body))) :]
    with contextlib.suppress(codec.ProtobufError):
        codec.decode(bytes(body))


def _decodes_or_is_refused_as_encoded(body: bytes, encoding: str) -> None:
    """The handler's contract for one body: samples, or Refused with 400/413; never anything else."""
    headers = Message()
    headers["Content-Type"] = "application/x-protobuf"
    headers["Content-Encoding"] = encoding
    status = None
    try:
        http_gateway.decode_write_request(headers, body)
    except http_gateway.Refused as refused:
        status = refused.status
    # 4xx only: a 5xx would be retried by the sender for ever (ADR 0033).
    assert status in (None, 400, 413)


_ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


@given(data=st.binary(max_size=256), with_magic=st.booleans())
def test_any_bytes_as_zstd_decode_or_are_refused(data: bytes, *, with_magic: bool) -> None:
    # Random bytes are nearly always refused at the header; the magic gets some past it.
    _decodes_or_is_refused_as_encoded((_ZSTD_MAGIC if with_magic else b"") + data, "zstd")


@given(series=st.lists(_WRITE_SERIES, max_size=3), checksum=st.booleans(), data=st.data())
def test_a_damaged_zstd_frame_decodes_or_is_refused(
    series: list[TimeSeries], *, checksum: bool, data: st.DataObject
) -> None:
    # Damage to a valid frame reaches the block decoder and the protobuf parsers under it.
    frame = bytearray(
        zstandard.ZstdCompressor(write_checksum=checksum).compress(
            encode_write_request(series, snappy=False)
        )
    )
    for _ in range(data.draw(st.integers(1, 3))):
        frame[data.draw(st.integers(0, len(frame) - 1))] = data.draw(st.integers(0, 255))
    del frame[data.draw(st.integers(0, len(frame))) :]
    frame += data.draw(st.binary(max_size=8))
    _decodes_or_is_refused_as_encoded(bytes(frame), "zstd")


@given(_U64, _LEADER_CHANGES, _LABELS, st.integers(0, 2**64 - 1))
def test_a_scraping_leader_entry_keeps_any_value_bit_for_bit(
    lsn: int, change: ScrapingLeaderChanged, labels: Labels, bits: int
) -> None:
    # NaN included, with any payload: a staleness marker can elect, so the
    # entry keeps it. Compared by bits, as NaN != NaN.
    value = struct.unpack("<d", struct.pack("<Q", bits))[0]
    entry = ScrapingLeaderEntry(lsn, change, DecidingSample(labels, value))
    [back] = decode_write(encode_write([entry]))
    assert isinstance(back, ScrapingLeaderEntry)
    assert (back.lsn, back.change, back.sample.labels) == (lsn, change, labels)
    assert struct.pack("<d", back.sample.value) == struct.pack("<d", value)


# The text format's lines (docs/adr/0024: every decoder is fuzzed). They mix valid and
# damaged pieces so the strategy reaches the label-pair loop, not only the first check.
_TEXT_NAME = st.sampled_from(["m", "__name__", "a", "b", "", "9x", "a-b", "é"])
_TEXT_VALUE = st.sampled_from(["", "1", "x", '\\"', "\\n", "\\", "a b", "}", "{", ","])
_TEXT_PAIR = st.builds(lambda n, v: f'{n}="{v}"', _TEXT_NAME, _TEXT_VALUE) | st.sampled_from(
    ["a", "=", '"', "a=1", ","]
)
_TEXT_HEAD = (
    st.builds(
        lambda name, pairs, close: f"{name}{{{','.join(pairs)}{close}",
        _TEXT_NAME,
        st.lists(_TEXT_PAIR, max_size=4),
        st.sampled_from(["}", "}", "", " }"]),
    )
    | _TEXT_NAME
)
_TEXT_NUMBER = st.sampled_from(["1", "-2.5", "NaN", "+Inf", "1e3", "x", "", "0x1"])
_TEXT_LINE = st.builds(
    lambda head, value, ts: " ".join(f for f in (head, value, ts) if f),
    _TEXT_HEAD,
    _TEXT_NUMBER,
    st.sampled_from(["", "", "1000", "-5", "1.5", "z"]),
) | st.sampled_from(["", "# c", "   "])
# The text format as the gateway reads it (docs/adr/0080): bytes, not text. Beside the
# lines above, what Python takes for a blank or a number and Prometheus does not, and
# bytes that are no UTF-8.
_GATEWAY_LINE = st.one_of(
    _TEXT_LINE.map(str.encode),
    st.builds(
        lambda head, blank, value, end: f"{head}{blank}{value}{end}".encode(),
        _TEXT_HEAD,
        st.sampled_from([" ", "\t", "\xa0", "\u2028", "\r", "\v", ""]),
        st.sampled_from(["1", "1_0", "٣", "-nan", "1e400", "nan", "1 5", "1 -5", "1 " + "9" * 19]),
        st.sampled_from(["", " ", "\r", "\x85", "\f"]),
    ),
    st.binary(max_size=20).map(lambda raw: raw.replace(b"\n", b"")),
    st.binary(max_size=8).map(lambda raw: b'm{a="' + raw.replace(b"\n", b"") + b'"} 1 5'),
    st.binary(max_size=8).map(lambda raw: b"#" + raw.replace(b"\n", b"")),
)


def _numbered(errors: list[str]) -> list[tuple[int, str]]:
    """The number and the reason of each refused line, which is one line itself and can
    be sent."""
    found = []
    for error in errors:
        assert "\n" not in error
        error.encode()
        match = re.fullmatch(r"line ([1-9][0-9]*): (.+)", error, re.DOTALL)
        assert match, error
        found.append((int(match[1]), match[2]))
    return found


def _bits(samples: list[ReportedSample]) -> list[tuple[object, int, bytes]]:
    return [(labels, at, struct.pack("<d", value)) for labels, at, value in samples]


@settings(deadline=None, max_examples=examples(300))
@given(lines=st.lists(_GATEWAY_LINE, max_size=6), cut=st.integers(0, 6))
def test_the_gateway_reads_each_line_of_a_text_by_itself(lines: list[bytes], cut: int) -> None:
    whole, errors = text_format.parse(b"\n".join(lines), 42)
    refused = _numbered(errors)
    assert [number for number, _ in refused] == sorted({number for number, _ in refused})
    for labels, at, _ in whole:
        assert 0 <= at < 2**63
        for name, value in labels:
            assert f"{name}{value}".encode().decode() == name + value
    # A line means the same wherever it stands: the text in two parts gives the same
    # samples, and the same refusals under later numbers.
    cut = min(cut, len(lines))
    first, first_errors = text_format.parse(b"\n".join(lines[:cut]), 42)
    rest, rest_errors = text_format.parse(b"\n".join(lines[cut:]), 42)
    assert _bits(whole) == _bits(first + rest)
    assert refused == [
        *_numbered(first_errors),
        *((number + cut, reason) for number, reason in _numbered(rest_errors)),
    ]
    event(f"samples {min(len(whole), 2)}, refused {min(len(refused), 2)}")


# A label value holds anything but what the format escapes, which is escaped here.
_ANY_LABELS = st.lists(
    st.tuples(st.from_regex(r"[A-Za-z_][A-Za-z0-9_]{0,4}", fullmatch=True), st.text(max_size=8)),
    max_size=4,
).map(tuple)
_BLANK = st.text(" \t", max_size=2)


@given(
    pairs=_ANY_LABELS,
    at=st.integers(0, 2**63 - 1),
    value=st.floats(allow_nan=False),
    blanks=st.tuples(*[_BLANK] * 8),
)
def test_the_gateway_reads_back_any_sample_written_as_text(
    pairs: tuple[tuple[str, str], ...], at: int, value: float, blanks: tuple[str, ...]
) -> None:
    def quoted(text: str) -> str:
        return text.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")

    a, b, c, d, e, f, g, h = blanks
    inside = ",".join(f'{b}{name}{c}={d}"{quoted(text)}"{e}' for name, text in pairs)
    line = f"{a}m{f}{{{inside}{b}}}{g}{value!r} {h}{at}{a}"
    assert text_format.parse(line.encode(), 42) == ([((("__name__", "m"), *pairs), at, value)], [])


# The whole path of a request: HTTP, the decoding, the port, the store. Good requests,
# then damaged ones. The oracle for the good ones is a store that takes the same samples
# by `append_batch`, less those whose labels name no series.
_PATH_LABELS = st.lists(
    st.tuples(st.sampled_from(["__name__", "host", "job"]), st.sampled_from(["a", "b", ""])),
    max_size=3,
).map(tuple) | st.sampled_from([(("__name__", "cpu"), ("host", h)) for h in "ab"])
_PATH_SAMPLES = st.lists(
    st.tuples(_PATH_LABELS, st.integers(0, 6), st.sampled_from([0.0, 1.0, -2.5])), max_size=5
)


type _PathRequest = tuple[str, dict[str, str], bytes, list[ReportedSample]]


@st.composite
def _path_request(draw: st.DrawFn) -> _PathRequest:
    """Target, headers, body, and the samples in it."""
    samples = draw(_PATH_SAMPLES)
    form = draw(st.sampled_from(["text", "snappy", "zstd"]))
    if form == "text":
        target, headers = gateway_serving.TEXT, {}
        body = "\n".join(
            "{" + ",".join(f'{name}="{text}"' for name, text in labels) + f"}} {value} {at}"
            for labels, at, value in samples
        ).encode()
    else:
        target = gateway_serving.WRITE
        headers = gateway_serving.SNAPPY if form == "snappy" else gateway_serving.ZSTD
        series = [TimeSeries(labels, ((at, value),), 0) for labels, at, value in samples]
        body = encode_write_request(series, snappy=form == "snappy")
        if form == "zstd":
            body = zstandard.ZstdCompressor().compress(body)
    return target, headers, body, samples


def _settled_by_a_batch(store: TimeSeriesStore, samples: list[ReportedSample]) -> int:
    """Write `samples` to `store` as `ingest` should: 204, or 400 if any is refused."""
    refused, good = False, []
    for labels, at, value in samples:
        try:
            good.append((normalize_labels(labels), at, value))
        except ValueError:
            refused = True
    return 400 if store.append_batch(good).rejected or refused else 204


@settings(deadline=None, max_examples=examples(100))
@given(
    good=st.lists(_path_request(), max_size=4),
    hurt=st.lists(_path_request(), max_size=3),
    data=st.data(),
)
def test_any_request_to_the_gateway_is_answered_and_a_good_one_written(
    good: list[_PathRequest], hurt: list[_PathRequest], data: st.DataObject
) -> None:
    with (
        socket_directory() as directory,
        Served(directory / "port") as ingest,
        gateway_serving.Front(ingest.gateway) as front,
        port_store() as oracle,
    ):
        for target, headers, body, samples in good:
            status = front.ask("POST", target, body, headers).status
            assert status == _settled_by_a_batch(oracle, samples)
            assert _logged(ingest.store) == _logged(oracle)
            event(f"good: {status}")
        for target, headers, body, _ in hurt:
            status = front.ask("POST", target, _damaged(body, data.draw), headers).status
            # Never a 5xx: the sender would repeat it for ever. What it writes, if it still
            # decodes, no oracle knows.
            assert status in (204, 400, 413)
            event(f"damaged: {status}")
        assert front.text("after 1 1\n") == (204, "")
        assert front.ask("GET", "/health").status == 200


def _logged(store: TimeSeriesStore) -> list[DomainEvent]:
    return [recorded.event for recorded in events_from(log_of(store))]


# The column codec (segment compaction): arbitrary bytes, and damaged real
# streams so fuzzing goes past the first varint. A decoder that accepts bytes
# re-encodes what it returned to exactly those bytes: the streams have one
# encoding per input, so a damaged stream is refused, never read as other data.
_COLUMN_FLOATS = st.floats() | st.integers(0, 2**64 - 1).map(
    lambda bits: struct.unpack("<d", struct.pack("<Q", bits))[0]
)


def _damaged(data: bytes, draw: _Draw) -> bytes:
    raw = bytearray(data)
    for _ in range(draw(st.integers(0, 3))):
        if raw:
            raw[draw(st.integers(0, len(raw) - 1))] = draw(st.integers(0, 255))
    del raw[draw(st.integers(0, len(raw))) :]
    return bytes(raw) + draw(st.binary(max_size=4))


def _timestamps_exact_or_refused(data: bytes, count: int) -> None:
    try:
        timestamps = decode_timestamps(data, count)
    except WALCorrupted:
        return
    assert encode_timestamps(timestamps) == data


def _values_exact_or_refused(data: bytes, count: int) -> None:
    try:
        values = decode_values(data, count)
    except WALCorrupted:
        return
    assert encode_values(values) == data


def _block_exact_or_refused(payload: bytes) -> None:
    try:
        timestamps, values = decode_block(payload)
    except WALCorrupted:
        return
    # zstd frames are not canonical (levels, checksums), the streams are.
    assert zstd.decompress(encode_block(timestamps, values)) == zstd.decompress(payload)


@given(st.binary(max_size=64), st.integers(-1, 12))
def test_any_bytes_as_timestamps_decode_exactly_or_are_corruption(data: bytes, count: int) -> None:
    _timestamps_exact_or_refused(data, count)


@given(st.binary(max_size=64), st.integers(-1, 12))
def test_any_bytes_as_values_decode_exactly_or_are_corruption(data: bytes, count: int) -> None:
    _values_exact_or_refused(data, count)


@given(st.lists(_INT64, max_size=8), st.data())
def test_damaged_timestamps_decode_exactly_or_are_corruption(
    timestamps: list[int], data: st.DataObject
) -> None:
    damaged = _damaged(encode_timestamps(timestamps), data.draw)
    _timestamps_exact_or_refused(damaged, len(timestamps) + data.draw(st.integers(-1, 1)))


@given(st.lists(_COLUMN_FLOATS | st.sampled_from([0.5, 1.0, 12.3, 100.0]), max_size=8), st.data())
def test_damaged_values_decode_exactly_or_are_corruption(
    values: list[float], data: st.DataObject
) -> None:
    damaged = _damaged(encode_values(values), data.draw)
    _values_exact_or_refused(damaged, len(values) + data.draw(st.integers(-1, 1)))


@given(data=st.binary(max_size=64), with_magic=st.booleans())
def test_any_bytes_as_a_column_block_decode_exactly_or_are_corruption(
    data: bytes, *, with_magic: bool
) -> None:
    _block_exact_or_refused((_ZSTD_MAGIC if with_magic else b"") + data)


@given(st.lists(st.tuples(_INT64, _COLUMN_FLOATS), max_size=6), st.data())
def test_a_damaged_column_block_decodes_exactly_or_is_corruption(
    pairs: list[tuple[int, float]], data: st.DataObject
) -> None:
    # Damage under the frame (a valid frame of damaged streams) reaches the
    # stream decoders; damage to the frame itself reaches zstd's.
    streams = zstd.decompress(encode_block([t for t, _ in pairs], [v for _, v in pairs]))
    if data.draw(st.booleans()):
        _block_exact_or_refused(zstd.compress(_damaged(streams, data.draw)))
    else:
        _block_exact_or_refused(_damaged(zstd.compress(streams), data.draw))


# The `.col` format (segment compaction): real files, damaged one record at
# a time and mostly resealed (COL_END's physical hash made right again), so
# the damage gets past the file's integrity to the decoders behind it.
# Whatever expand accepts is a segment that builds back to the same `.col`
# streams and expands to the same records again: one encoding per segment,
# up to where blocks are cut (a measure of zstd's output, not a rule over
# the samples). read_index and read_block re-encode what they return.
_COL_TYPES = st.sampled_from(
    [
        RecordType.COL_HEADER,
        RecordType.COL_BLOCK,
        RecordType.COL_RECORDS,
        RecordType.COL_FRAME,
        RecordType.COL_INDEX,
        RecordType.COL_END,
        RecordType.SEGMENT_HEADER,
        RecordType.SNAPSHOT,
        RecordType.SNAPSHOT_END,
    ]
)
_COL_STREAMS = (RecordType.COL_RECORDS, RecordType.COL_FRAME, RecordType.COL_INDEX)


@functools.cache
def _real_cols() -> tuple[tuple[tuple[int, int, bytes], ...], ...]:
    segments: list[list[Any]] = [
        [
            [defined(0), defined(1), sample_events(0, 2, float("nan"))],
            DeliveryRestored(1),
        ],
        [[sample_events(0, t, t / 10) for t in range(1, 12)]],
        [[[ScrapingLeaderChanged("c", None, "r1", 3), *sample_events(5, 3, -0.0)]]],
        [RetentionForced(0, 9, "x", 4)],
    ]
    # Big enough for real layouts of several records: 3500 series of one
    # random sample, so 2+ packed COL_BLOCK records and an INDEX stream
    # (random value ranges) of 2+ records, where "packed apart" and a stream
    # record of the wrong size can be reached from real files.
    rng = random.Random(11)
    segments.append(
        [
            [
                [*defined(i)[:1], *sample_events(i, rng.getrandbits(40), rng.random())]
                for i in range(3500)
            ]
        ]
    )
    out = []
    for steps in segments:
        records = closed_segment(steps)
        out.append(tuple(on_medium(build(bytes(range(16)), 0, records).records)))
    return tuple(out)


def _stream_of(col: Sequence[tuple[int, int, bytes]], rtype: int) -> bytes:
    """A stream's bytes: one zstd frame over its records' payloads (none: empty)."""
    frame = b"".join(p for _, t, p in col if t == rtype)
    return zstd.decompress(frame) if frame else b""


def _col_exact_or_refused(col: Sequence[tuple[int, int, bytes]]) -> None:
    # skim (what deleting a `.col` reads) checks a part of what expand
    # checks and decodes no block: it may accept a file expand refuses (a
    # block forged past the physical hash), never refuse one expand accepts,
    # and on those it says what the expanded records say. Anything else it
    # raises is a bug the fuzz finds here.
    try:
        skimmed = skim(col)
    except WALCorrupted:
        skimmed = None
    try:
        out = list(expand(col))
    except WALCorrupted:
        pass
    else:
        header = decode_segment_header(out[0][1], out[0][2])
        again = on_medium(build(header.log_id, header.start, out).records)
        assert list(expand(again)) == out
        for stream in _COL_STREAMS:
            assert _stream_of(again, stream) == _stream_of(col, stream)
        assert skimmed is not None
        assert skimmed.events == expanded_answer(out)
    try:
        index = read_index(col)
    except WALCorrupted:
        pass
    else:
        # COL_END: INDEX_OFFSET|INDEX_COUNT|PHYSICAL_HASH; the index's records
        # are the INDEX_COUNT before it.
        _, count, _ = struct.unpack("<QI32s", col[-1][2])
        frame = b"".join(p for _, _, p in col[len(col) - 1 - count : -1])
        stored = zstd.decompress(frame) if frame else b""
        assert compacted.encode_index(index.blocks) == stored
    for _, rtype, payload in col:
        if rtype != RecordType.COL_BLOCK:
            continue
        try:
            places = compacted.framed_blocks(payload)
        except WALCorrupted:
            continue
        for within, length in places:
            try:
                series_id, ts, values = read_block(payload, within, length)
            except WALCorrupted:
                continue
            block = payload[within : within + length]
            assert struct.pack("<QI", series_id, length - 12) == block[:12]
            # The u64 WAL timestamps as the int64 of the same bits the codec holds.
            encoded = encode_block([t - 2**64 if t >= 2**63 else t for t in ts], values)
            assert zstd.decompress(encoded) == zstd.decompress(block[12:])


def _damaged_col(
    data: st.DataObject,
    cols: Callable[[], tuple[tuple[tuple[int, int, bytes], ...], ...]] = _real_cols,
) -> list[tuple[int, int, bytes]]:
    """A real `.col` of `cols()`, one record damaged and mostly sealed again (see above)."""
    col = list(data.draw(st.sampled_from(cols())))
    at = data.draw(st.integers(0, len(col) - 1))
    offset, rtype, payload = col[at]
    match data.draw(st.sampled_from(["bytes", "under zstd", "type", "drop", "copy"])):
        case "bytes":
            col[at] = (offset, rtype, _damaged(payload, data.draw))
        case "under zstd" if rtype == RecordType.COL_BLOCK:
            # Damage the streams inside a valid frame: the stream decoders see
            # it. The record's first block, its head's LENGTH kept right.
            series_id, length = struct.unpack_from("<QI", payload)
            streams = _damaged(zstd.decompress(payload[12 : 12 + length]), data.draw)
            block = zstd.compress(streams)
            rest = payload[12 + length :]
            col[at] = (offset, rtype, struct.pack("<QI", series_id, len(block)) + block + rest)
        case "under zstd" if rtype in _COL_STREAMS:
            # The whole stream, not the drawn record: a stream is one zstd
            # frame cut every COL_RECORD_TARGET bytes, so a record of one
            # that spans several (the big real `.col`'s INDEX spans two) is
            # a piece of a frame, which zstd alone can't open. Damaged under
            # zstd, then cut again as the builder cuts (tests/test_compacted.py's `stream_records`)
            # and spliced in place of the stream's records (offsets from the
            # first on, as appended; later records keep theirs, as the
            # other cases leave them, for the reseal below to settle).
            # Options were damaging only one-record streams (the INDEX of
            # several records never damaged under zstd) or this.
            mine = [i for i, (_, t, _) in enumerate(col) if t == rtype]
            frame = b"".join(col[i][2] for i in mine)
            streams = _damaged(zstd.decompress(frame), data.draw)
            spliced, position = [], col[mine[0]][0]
            for t, p in stream_records(rtype, streams):
                spliced.append((position, t, p))
                position += HEADER_SIZE + len(p)
            col[mine[0] : mine[-1] + 1] = spliced
        case "type":
            col[at] = (offset, data.draw(_COL_TYPES | _RECORD_TYPES), payload)
        case "drop":
            del col[at]
        case "copy":
            col.insert(at, col[at])
        case _:
            col[at] = (offset, rtype, payload + b"\x00")
    # A record the medium can hold: damage that grows a record already at
    # the limit (the real `.col` has them) makes one no writer could write,
    # which the medium refuses (ValueError) before any reader sees it.
    assume(all(len(p) <= MAX_PAYLOAD_SIZE for _, _, p in col))
    # Mostly sealed again: half with COL_END's index pointers made right too
    # (else any resized record before the index is refused there, first).
    match data.draw(st.sampled_from(["as is", "hash", "hash and index", "hash and index"])):
        case "hash" if is_complete(col) and len(col[-1][2]) >= 32:
            col = reseal(col)
        case "hash and index":
            col = seal([(t, p) for _, t, p in col if t != RecordType.COL_END])
        case _:
            pass  # as is
    return col


@settings(deadline=None)
@given(st.data())
def test_a_damaged_col_expands_exactly_or_is_corruption(data: st.DataObject) -> None:
    _col_exact_or_refused(_damaged_col(data))


@functools.cache
def _decided_cols() -> tuple[tuple[tuple[int, int, bytes], ...], ...]:
    """The `.col` of a segment whose records hold decisions: several on one
    sample, and on its last sample (tests/test_compacted.py). Built when a
    test runs, not when this module is collected."""
    return (tuple(on_medium(build(LOG, 0, closed_segment(DECIDED_STEPS)).records)),)


@settings(deadline=None)
@given(st.data())
def test_a_damaged_col_with_decisions_expands_exactly_or_is_corruption(data: st.DataObject) -> None:
    _col_exact_or_refused(_damaged_col(data, _decided_cols))


@settings(deadline=None)
@given(
    records=st.lists(st.tuples(_COL_TYPES, st.binary(max_size=48)), max_size=8),
    sealed=st.booleans(),
)
def test_any_col_records_expand_exactly_or_are_corruption(
    records: list[tuple[int, bytes]], *, sealed: bool
) -> None:
    col = on_medium(records)
    if sealed and is_complete(col) and len(col[-1][2]) >= 32:
        col = reseal(col)
    _col_exact_or_refused(col)


# A `.col` whose RECORDS hold one decision item damaged, every hash but the
# chain's made right. expand refuses it whatever the damage: an item that
# still decodes rebuilds other bytes than the segment's, which its chain
# hash refuses. skim reads each entry alone and checks no chain: it refuses
# what no entry alone can hold, and may read the rest (a BACK one off reads
# as a cause one byte off; the physical hash guards the pairing).
_ITEM_DAMAGE = [
    "back 0",
    "cause before the log's start",
    "back off by one",
    "count 0",
    "unknown type",
    "phase and alert swapped",
    "truncated",
    "trailing byte",
    "check not UTF-8",
    "a sample instead",
    "byte flipped",
]
_ITEM_ALWAYS_REFUSED = frozenset(_ITEM_DAMAGE) - {
    "back off by one",
    "phase and alert swapped",
    "byte flipped",
}


@settings(deadline=None, max_examples=examples(200))
@given(st.data())
def test_a_col_whose_records_hold_a_damaged_decision_is_refused(data: st.DataObject) -> None:
    records = closed_segment(DECIDED_STEPS)
    head, blocks, streams = sections(list(_decided_cols()[0]))
    listed = stream_items(streams)
    decisions = [i for i, (item, entry) in enumerate(listed) if entry and item[0] in (3, 4)]
    items = [item for item, _ in listed]
    decided = decided_in(records)
    assert len(decisions) == len(decided)
    k = data.draw(st.integers(0, len(decisions) - 1), label="decision")
    at, (entry, _) = decisions[k], decided[k]
    item = bytearray(items[at])
    # A phase change: TYPE|BACK u16|SERIES_ID u64|FROM|TO|SINCE u64|COUNT u32|CHECK.
    # An alert change: TYPE|BACK u16|SERIES_ID u64|FROM|TO|CHECK.
    check_at = 1 + 2 + 8 + 2 + (12 if item[0] == 3 else 0)
    how = data.draw(st.sampled_from(_ITEM_DAMAGE), label="damage")
    match how:
        case "back 0":
            item[1:3] = struct.pack("<H", 0)
        case "cause before the log's start":
            item[1:3] = struct.pack("<H", entry.lsn + 1)
        case "back off by one":
            (back,) = struct.unpack_from("<H", item, 1)
            item[1:3] = struct.pack("<H", back + data.draw(st.sampled_from([-1, 1])))
        case "count 0" if item[0] == 3:
            item[21:25] = struct.pack("<I", 0)
        case "count 0":
            how = "none"
        case "unknown type":
            item[0] = data.draw(st.sampled_from([0x05, 0x09, 0xFF]))
        case "phase and alert swapped":
            item[0] ^= 3 ^ 4
        case "truncated":
            del item[data.draw(st.integers(1, len(item) - 1)) :]
        case "trailing byte":
            item.append(0)
        case "check not UTF-8":
            item[check_at + 2] = 0xFF
        case "a sample instead":
            item = bytearray(b"\x00" + struct.pack("<QQd", entry.event.series_id, 1, 1.0))
        case "byte flipped":
            flip = data.draw(st.integers(0, len(item) - 1), label="flip at")
            item[flip] ^= data.draw(st.integers(1, 255), label="xor")
        case _:
            raise AssertionError(f"no such damage: {how}")
    event(f"damage: {how}")
    event(f"decision: {type(entry.event).__name__}")
    if how == "none":
        return
    items[at] = bytes(item)
    streams[RecordType.COL_RECORDS] = b"".join(varint(len(i)) + i for i in items)
    damaged = assemble(head, blocks, streams)
    with pytest.raises(WALCorrupted):
        list(expand(damaged))
    try:
        skim(damaged)
    except WALCorrupted:
        event("skim refused")
    else:
        event("skim read it")
        assert how not in _ITEM_ALWAYS_REFUSED, how
    _col_exact_or_refused(damaged)


# The selective read (the read API, tests/test_read_series.py): a damaged
# `.col` on a medium, read through its tail (read_tail) and the blocks its
# index picks (select). What it returns is never wrong: for a file expand
# accepts, exactly the samples the segment holds, in the read's order; for
# one it refuses (damage a selective read doesn't read, or an index it can't
# check without decoding what it skips), only samples the file's blocks
# hold, of the series and times asked for. Otherwise WALCorrupted.
def _segment_samples(records: Sequence[tuple[int, int, bytes]]) -> list[tuple[int, int, int]]:
    """(series, time, bits) a segment's records hold, by series id then log
    order: the read API's order, from the records, not from any read code."""
    by_series: dict[int, list[tuple[int, int]]] = {}
    for lsn, rtype, payload in records:
        if rtype != RecordType.EVENTS:
            continue  # the head, facts, deliveries: no samples
        for entry in decode_record(lsn, rtype, payload):
            if isinstance(entry.event, SampleAppended):
                sample = entry.event.sample
                by_series.setdefault(entry.event.series_id, []).append(
                    (sample.timestamp, _float_bits(sample.value))
                )
    return [(sid, t, bits) for sid in sorted(by_series) for t, bits in by_series[sid]]


def _float_bits(value: float) -> int:
    bits: int = struct.unpack("<Q", struct.pack("<d", value))[0]
    return bits


def _block_samples(col: Sequence[tuple[int, int, bytes]]) -> set[tuple[int, int, int]]:
    """Every (series, time, bits) a block of the file decodes to, wherever it is."""
    held: set[tuple[int, int, int]] = set()
    for _, rtype, payload in col:
        if rtype != RecordType.COL_BLOCK:
            continue
        with contextlib.suppress(WALCorrupted):
            for within, length in compacted.framed_blocks(payload):
                with contextlib.suppress(WALCorrupted):
                    series_id, ts, values = read_block(payload, within, length)
                    held.update(
                        (series_id, t, _float_bits(v)) for t, v in zip(ts, values, strict=True)
                    )
    return held


def _selected_exactly_or_refused(
    col: Sequence[tuple[int, int, bytes]], series_ids: Collection[int], start_ts: int, end_ts: int
) -> None:
    file = MemoryMedium().open("wal/00000000000000000000.col")
    list(file.recover())
    for _, rtype, payload in col:
        file.append(rtype, payload)
    col = list(file.read())  # at the offsets a medium gives them
    try:
        index = read_tail(file.read, file.end)
        rows = [
            (sid, t, _float_bits(v))
            for sid, t, v in select(index.blocks, file.read, series_ids, start_ts, end_ts)
        ]
    except WALCorrupted:
        event("selective read: refused")
        return
    try:
        records = list(expand(col))
    except WALCorrupted:
        event(f"selective read: read {'some' if rows else 'none'}, expand refused")
        held = _block_samples(col)
        assert all(r in held and r[0] in series_ids and start_ts <= r[1] < end_ts for r in rows)
        # And in the read API's order, none twice: series, then time, strictly
        # (a series' samples have distinct times). Sound because of two
        # checks, one for each way a forger could break it with every hash
        # made right: a resealed index that names a block twice, or out of
        # order, is refused before any block is read (read_tail), and a
        # block whose own times repeat or go back is refused as it is
        # decoded (read_block), though its count, first and last time match
        # its entry. Without the second, this held only as long as the
        # fuzz didn't find such a block.
        assert all((a[0], a[1]) < (b[0], b[1]) for a, b in itertools.pairwise(rows))
        return
    event(f"selective read: read {'some' if rows else 'none'}, expand accepted")
    assert index == read_index(col)
    assert rows == [
        r for r in _segment_samples(records) if r[0] in series_ids and start_ts <= r[1] < end_ts
    ]


_SERIES_READ = st.sets(st.integers(0, 6), max_size=4) | st.just(range(4000))
# (start, end): the whole range (so a file expand accepts is read for real),
# the real files' small times (1 to 11), or anywhere in their random 40-bit
# ones; some empty or reversed.
_RANGE_READ = st.one_of(
    st.just((0, 2**64)),
    st.tuples(st.integers(0, 14), st.integers(-2, 14)).map(lambda r: (r[0], r[0] + r[1])),
    st.tuples(st.integers(0, 2**40), st.integers(-2, 2**39)).map(lambda r: (r[0], r[0] + r[1])),
)


@settings(deadline=None)
@given(st.data(), _SERIES_READ, _RANGE_READ)
def test_a_damaged_col_reads_selectively_exactly_or_is_corruption(
    data: st.DataObject, ids: Collection[int], read_range: tuple[int, int]
) -> None:
    _selected_exactly_or_refused(_damaged_col(data), ids, *read_range)


def _cut_one_byte_past_its_first_block() -> list[tuple[int, bytes]]:
    """The first real `.col` (_real_cols), its COL_BLOCK record cut one byte
    into its second block, sealed again with the index as written: the input
    the fuzz found (st.data() draws can't be an @example, so it is spelled
    out here). Its first block is whole and its entry right; expand refuses
    the record, so a selective read must too."""
    segment = [
        [defined(0), defined(1), sample_events(0, 2, float("nan"))],
        DeliveryRestored(1),
    ]
    parts = build(bytes(range(16)), 0, closed_segment(segment)).records[:-1]
    at = next(i for i, (rtype, _) in enumerate(parts) if rtype == RecordType.COL_BLOCK)
    payload = parts[at][1]
    first = compacted.framed_blocks(payload)[0][1]
    parts[at] = (RecordType.COL_BLOCK, payload[: first + 1])
    return [(rtype, payload) for _, rtype, payload in seal(parts)]


@settings(deadline=None)
@given(
    st.lists(st.tuples(_COL_TYPES, st.binary(max_size=48)), max_size=8), _SERIES_READ, _RANGE_READ
)
@example(_cut_one_byte_past_its_first_block(), range(4000), (2, 3))
def test_any_col_records_read_selectively_exactly_or_are_corruption(
    records: list[tuple[int, bytes]], ids: Collection[int], read_range: tuple[int, int]
) -> None:
    _selected_exactly_or_refused(on_medium(records), ids, *read_range)


@settings(deadline=None)
@given(st.sampled_from(_real_cols()), _SERIES_READ, _RANGE_READ)
def test_a_col_reads_selectively_as_it_expands(
    col: Sequence[tuple[int, int, bytes]], ids: Collection[int], read_range: tuple[int, int]
) -> None:
    # Undamaged: the selective read against the whole file's expansion, for
    # any series and range (the damaged files above mostly refuse).
    _selected_exactly_or_refused(col, ids, *read_range)


# `gregoreo explain --group`: the one argument the command parses itself.

_HEX = set("0123456789abcdef")
_LABEL_NAMES = st.from_regex(r"[A-Za-z_][A-Za-z0-9_]{0,6}", fullmatch=True)


@given(
    st.one_of(
        st.text(),
        st.text(alphabet="0123456789abcdefABCDEF \n_+-xX\u0660", min_size=14, max_size=18),
        st.text(alphabet='{}=,"\\ \nahost_1', max_size=24),
    )
)
@example("0" * 16)
@example('{a="\\q"}')
@example("{")
@example("}")
@example('{a="b"}}')
def test_a_group_argument_parses_exactly_or_is_refused(text: str) -> None:
    """Any text: a key exactly when it is 16 lowercase ASCII hex characters, a
    label set whose key is that set's, or ValueError naming the text; never
    another exception."""
    try:
        (key, labels), refusal = parse_group(text), None
    except ValueError as error:
        key, labels, refusal = "", None, str(error)
    if refusal is not None:
        assert repr(text) in refusal
        assert not (len(text) == 16 and set(text) <= _HEX)
    elif labels is None:
        assert key == text
        assert len(key) == 16
        assert set(key) <= _HEX
    else:
        assert key == group_key(labels)


@given(st.dictionaries(_LABEL_NAMES, st.text(), max_size=4))
def test_a_group_written_as_prometheus_writes_it_parses_back(pairs: dict[str, str]) -> None:
    """The braces form round-trips: any labels, any values (quotes, backslashes,
    newlines, commas, braces), written as /status writes a series."""
    labels = Labels.of(pairs)
    assert parse_group(series_text(labels)) == (group_key(labels), labels)


# `query`'s URLs: a path and a query string from anyone. Every target is
# answered 200, 400, 404 or 405, never 500 and never an exception: the
# parser is the first thing a request meets, and a bug in it would be a 500
# for a typo. The body is JSON, but for a page: HTML, 200, or a page route's
# 400 or 404 with a way back (a page's wrong address is a page); never for
# an API route (the stream route aside).

_ROUTE_WORDS = st.sampled_from(
    [
        *("", "api", "shard", "checks", "alerts", "timeline", "series", "events", "hot", "cold"),
        *("%", "%2F", "%zz", "%C5", "%C5%BC", "+", "ż", "1", "01", "-1", "1-0", "?", "#", "."),
    ]
)
_PARAM_NAMES = st.sampled_from(
    ["before", "limit", "check", "group_key", "opening_lsn", "after", "x", "", "%zz", "lim%69t"]
)
_PARAM_VALUES = st.one_of(
    st.integers(-5, 2_000).map(str),
    st.sampled_from(["", "hot", "%", "%zz", "+", "1-0", "9" * 25, "0123456789abcdef"]),
    st.text(max_size=8),
)


@pytest.fixture(scope="module")
def query_live(tmp_path_factory: pytest.TempPathFactory) -> Iterator[LiveShard]:
    """A LiveShard over a store with an open alert, folded."""
    data = tmp_path_factory.mktemp("query") / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with open_live_shard(data, None) as live:
        live.tick()
        yield live


@st.composite
def _targets(draw: st.DrawFn) -> str:
    """A target shaped like the routes: words, keys and LSNs, odd escapes, params."""
    segments = draw(st.lists(st.one_of(_ROUTE_WORDS, st.text(max_size=6)), max_size=6))
    target = draw(st.sampled_from(["/", "", "//"])) + "/".join(segments)
    if draw(st.booleans()):
        pairs = draw(st.lists(st.tuples(_PARAM_NAMES, _PARAM_VALUES), max_size=4))
        target += "?" + "&".join(
            name + draw(st.sampled_from(["=", "", "=="])) + value for name, value in pairs
        )
    return target


def _a_page_answer(status: int, target: str, body: bytes) -> None:
    """An HTML answer: the page (200), or a page route's refusal (400, 404)
    with a link back to the status page; never an API route's."""
    assert not target.startswith("/api/"), (target, status)
    if status != 200:
        assert status in (400, 404), (target, status)
        assert re.search(rb'<a\s[^>]*href="/', body), (target, body[:200])


# A static file's type by its suffix: the standard media types, written
# here, not read from the server's table.
_STATIC_TYPES = {
    ".js": "text/javascript",
    ".css": "text/css",
    ".svg": "image/svg+xml",
    ".ico": "image/x-icon",
}


def _a_static_answer(method: str, status: int, target: str, content_type: str) -> bool:
    """Whether the answer is one of the page's static files: a GET of a
    `/static/` path answered 200, of its suffix's type. Neither JSON nor
    HTML: a favicon is an icon. Any other answer there is not a file and
    is checked as the API's: another method's 405, a missing file's 404.

    The path is what comes before the first `?`, as the server's router
    takes it (query_http.respond: `target.partition("?")`), not
    `urllib.parse.urlsplit(target).path`. urlsplit reads a URL, not a
    request target: it raises on `//[` (an unclosed IPv6 host), takes
    `//x/static/a.js` for host `x` and path `/static/a.js`, and drops a
    `#fragment`, none of which the server does."""
    path = target.partition("?")[0]
    suffix = "." + path.rpartition(".")[2]
    if not (method == "GET" and status == 200 and path.startswith("/static/")):
        return False
    assert suffix in _STATIC_TYPES, (target, content_type)
    assert content_type.split(";")[0] == _STATIC_TYPES[suffix], (target, content_type)
    return True


def _answered_within_the_four(
    live: LiveShard, method: str, target: str, last_event_id: str | None
) -> None:
    answer = respond(live, method, target, last_event_id)
    if isinstance(answer, Stream):
        assert method == "GET"
        return
    assert answer.status in (200, 400, 404, 405)
    if answer.content_type.startswith("application/json"):
        body = json.loads(answer.body)
        assert ("error" in body) == (answer.status != 200)
    elif _a_static_answer(method, answer.status, target, answer.content_type):
        return
    else:
        assert answer.content_type.startswith("text/html"), answer.content_type
        _a_page_answer(answer.status, target, answer.body)


@given(st.text(), st.one_of(st.none(), st.text()))
@example("/api/checks/%", None)
@example("/api/timeline?limit=99999999999999999999999999", None)
@example("/events", "1-0\n")
@example("/checks/", None)  # an empty check name: a page route's 404, HTML
@example("/static/favicon.ico", None)  # an icon: neither JSON nor HTML
def test_any_target_is_answered_200_400_404_or_405(
    query_live: LiveShard, target: str, last_event_id: str | None
) -> None:
    _answered_within_the_four(query_live, "GET", target, last_event_id)


@given(
    _targets(),
    st.sampled_from(["GET", "GET", "GET", "POST", "HEAD", "DELETE"]),
    st.one_of(
        st.none(), st.text(max_size=12), st.from_regex(r"[0-9]{1,4}-[0-9]{1,3}", fullmatch=True)
    ),
)
@example("/checks/", "GET", None)
@example("/static/favicon.ico", "GET", None)
@example("/static/.svg", "POST", None)  # not GET: a 405, JSON
@example("/static/missing.svg", "GET", None)  # no such file: a 404, JSON
def test_any_route_shaped_target_is_answered_200_400_404_or_405(
    query_live: LiveShard, target: str, method: str, last_event_id: str | None
) -> None:
    _answered_within_the_four(query_live, method, target, last_event_id)


@given(st.text())
@example("0-0")
@example("12-3")
def test_an_event_id_parses_to_the_position_it_writes_or_is_none(text: str) -> None:
    position = parse_event_id(text)
    if position is not None:
        assert event_id(position) == text


# The same through a real socket: any method token and any target, sent as
# bytes, answered with JSON and a documented status (the stream aside).

_ANSWERED = {200, 400, 404, 405, 414, 431, 505}
_TOKEN = st.text(
    alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!#$%&'*+-.^_`|~",
    min_size=1,
    max_size=10,
)
_RAW_TARGET = st.one_of(
    _targets().filter(lambda t: t and t.isascii() and not any(c.isspace() for c in t)),
    st.text(
        alphabet=st.characters(min_codepoint=0x21, max_codepoint=0xFF), min_size=1, max_size=40
    ),
)


@pytest.fixture(scope="module")
def query_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    """A real `serve_query` over a store with an open alert: its base URL."""
    data = tmp_path_factory.mktemp("socket") / "data"
    with open_disk_store(data, [hot()], Receipts(), lambda: WALL) as store:
        store.append(A, 1_000, 0.95)
    with serving(data) as (url, _):
        yield url


@settings(max_examples=60, deadline=None)
@given(_TOKEN, _RAW_TARGET)
@example("GET", "/checks/")
@example("GET", "/static/favicon.ico")
@example("0", "/static/.svg")  # not GET: a 405, JSON
@example("GET", "/static/missing.svg")  # no such file: a 404, JSON
@example("0", "//[")  # a target urllib.parse can't split: a 405, JSON
@example("HEAD", "0")  # a 405 as for any method but GET, and no body
@example("HEAD", "\xa0")  # a line refused before its method is read: a 400, JSON
def test_any_method_and_target_through_a_socket_is_answered_json(
    query_url: str, method: str, target: str
) -> None:
    parsed = urllib.parse.urlsplit(query_url)
    request = f"{method} {target} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n"
    with socket.create_connection((parsed.hostname, parsed.port), timeout=10) as connection:
        connection.sendall(request.encode("latin-1"))
        answer = b""
        while b"\r\n\r\n" not in answer and (chunk := connection.recv(65536)):
            answer += chunk
        head, _, body = answer.partition(b"\r\n\r\n")
        lines = head.decode("latin-1").split("\r\n")
        status = int(lines[0].split()[1])
        headers = dict(line.split(": ", 1) for line in lines[1:])
        if headers["Content-Type"].startswith("text/event-stream"):
            assert (method, status) == ("GET", 200)
            return
        while chunk := connection.recv(65536):
            body += chunk
    assert status in _ANSWERED
    if _a_static_answer(method, status, target, headers["Content-Type"]):
        return
    if headers["Content-Type"].startswith("text/html"):
        _a_page_answer(status, target, body)
        return
    assert headers["Content-Type"] == "application/json; charset=utf-8"
    assert headers.get("Allow") == ("GET" if status == 405 else None)
    if method == "HEAD" and status == 405:
        # The headers another method gets, Content-Length included, without what they are of.
        assert int(headers["Content-Length"]) > 0
        assert body == b""
        return
    assert ("error" in json.loads(body)) == (status != 200)


# The request line's separators: a biased generator of `METHOD target
# VERSION` lines whose gaps are SP or the other whitespace `str.split()`
# splits on (HTAB, NBSP and NEL as latin-1 bytes, 0x1c-0x1f, VT, FF), with
# trailing separators. No line here is a real HTTP/0.9 GET (tests/
# test_query_http.py, `http_0_9`): every one is refused, and every refusal,
# a two-word one of HTTP/0.9's shape (`BAD /`) included, goes out with a
# status line and JSON `{"error"}`, whatever the standard library's patch
# version leaves in `request_version` (3.14.5 left HTTP/0.9 for `BAD /`,
# a bare body; 3.14.11 clears it).

_SEPARATOR = st.sampled_from(
    [" ", " ", " ", "\t", "\xa0", "\x85", "\x1c", "\x1d", "\x1e", "\x1f", "\x0b", "\x0c"]
)
"""SP, three times as likely as each other: a line of SPs alone is HTTP/1.x."""
_GAP = st.lists(_SEPARATOR, min_size=1, max_size=2).map("".join)
_METHOD = st.sampled_from(["POST", "BAD", "X", "0", "FOO"])
_LINE_TARGET = st.sampled_from(["/", "/api/shard", "\xa0", "/a"])
_VERSION = st.sampled_from([None, "HTTP/1.1", "HTTP/1.0", "HTTP/2.0", "HTTP/x", "HTTP/1.x"])


@settings(max_examples=150, deadline=None)
@given(
    _METHOD,
    _GAP,
    _LINE_TARGET,
    _GAP,
    _VERSION,
    st.one_of(st.just(""), _GAP),
)
@example("GET", " ", "/", "\t", "HTTP/2.0", "")
@example("GET", " ", "/", "\xa0", "HTTP/2.0", "")
@example("GET", " ", "/", "\xa0", "HTTP/x", "")
@example("X", " ", "\xa0", " ", "HTTP/1.1", "")
@example("BAD", "\t", "/", "", None, "")
@example("BAD", " ", "/", "", None, " ")
@example("BAD", " ", "/", "", None, "")
def test_every_refused_request_line_gets_a_status_line(
    query_url: str,
    method: str,
    gap: str,
    target: str,
    gap2: str,
    version: str | None,
    trailing: str,
) -> None:
    from tests.test_query_http import assert_status_line_and_json, http_0_9, raw_answer

    # GET only in the examples, each refused by its version: a two-word GET is
    # answered, not refused, and its bare page is HTTP/0.9's success.
    line = f"{method}{gap}{target}{'' if version is None else gap2 + version}{trailing}"
    request = (line + "\r\nConnection: close\r\n\r\n").encode("latin-1")
    assert not http_0_9(request), line
    two = len(line.split()) == 2 and len(line.split(" ")) == 2
    event("two words both ways, HTTP/0.9's shape" if two else "other words")
    for separator in sorted({c for c in line if c.isspace()}):
        event(f"separator {separator!r}")
    assert_status_line_and_json(raw_answer(query_url, request))


# The journal (gregoreo/deliver/adapters/journal/journal.py) over bytes it did not write:
# arbitrary ones mixed with the hostile ones of tests/test_journal.py. It reads them only to
# end the last line, and changes nothing else.


@settings(deadline=None)
@given(st.data())
def test_a_journal_ends_the_last_line_it_finds_and_changes_nothing_else(
    tmp_path_factory: pytest.TempPathFactory, data: st.DataObject
) -> None:
    from gregoreo.deliver.adapters.journal.journal import Journal
    from tests.test_journal import HOSTILE

    pieces = st.one_of(st.sampled_from(HOSTILE), st.binary(max_size=48))
    raw = b"".join(data.draw(st.lists(pieces, max_size=4)))
    path = tmp_path_factory.mktemp("journal") / "journal"
    path.write_bytes(raw)
    Journal(path).close()
    ended = raw == b"" or raw.endswith(b"\n")
    event("ended" if ended else "torn")
    assert path.read_bytes() == (raw if ended else raw + b"\n")


# The build child's frame (gregoreo/ingest/infrastructure/build_child.py). The
# frames here are written by `_build_frame`, a second writer of the format, so
# `encode` is checked against it and `decode` never reads only its own side.

_BUILD_RECORDS = st.lists(st.tuples(st.integers(0, 255), st.binary(max_size=24)), max_size=4)
_PHYSICAL_HASHES = st.binary(min_size=32, max_size=32)
# Counts and lengths no frame here holds, up to the largest a u32 can say.
_HOSTILE_U32 = st.sampled_from([2**16, 2**24, 2**31, 2**32 - 2, 2**32 - 1])


def _build_frame(
    records: Sequence[tuple[int, bytes]],
    physical_hash: bytes,
    count: int | None = None,
    lengths: Mapping[int, int] | None = None,
) -> bytes:
    """The frame of a build; `count` and `lengths` (by record) replace the true ones."""
    parts = [struct.pack("<I", len(records) if count is None else count)]
    for i, (rtype, payload) in enumerate(records):
        parts += [struct.pack("<BI", rtype, (lengths or {}).get(i, len(payload))), payload]
    return b"".join([*parts, physical_hash])


@given(_BUILD_RECORDS, _PHYSICAL_HASHES)
def test_a_build_frames_as_the_reference_and_decodes_back(
    records: list[tuple[int, bytes]], physical_hash: bytes
) -> None:
    from gregoreo.ingest.infrastructure.build_child import decode, encode

    built = compacted.Built(records, physical_hash)
    frame = _build_frame(records, physical_hash)
    assert encode(built) == frame
    assert decode(frame) == built


@st.composite
def _damaged_build_frames(draw: st.DrawFn) -> bytes:
    """One kind of damage a frame, so that some still decode, to another build."""
    records = draw(_BUILD_RECORDS.filter(bool))
    physical_hash = draw(_PHYSICAL_HASHES)
    kind = draw(st.sampled_from(["count", "length", "one byte", "several bytes"]))
    if kind == "count":
        return _build_frame(records, physical_hash, count=draw(_HOSTILE_U32 | st.integers(0, 5)))
    if kind == "length":
        at = draw(st.integers(0, len(records) - 1))
        length = draw(_HOSTILE_U32 | st.integers(0, 40))
        return _build_frame(records, physical_hash, lengths={at: length})
    frame = bytearray(_build_frame(records, physical_hash))
    if kind == "several bytes":
        return _damaged(bytes(frame), draw)
    frame[draw(st.integers(0, len(frame) - 1))] ^= draw(st.integers(1, 255))
    return bytes(frame)


@given(st.binary(max_size=96) | _damaged_build_frames())
@example(b"\xff" * 4 + b"\x00" * 32)
@example(b"\x01\x00\x00\x00\x07" + b"\xff" * 4 + b"\x00" * 32)
def test_any_bytes_as_a_build_frame_decode_exactly_or_are_refused(data: bytes) -> None:
    from gregoreo.ingest.infrastructure.build_child import BadBuild, decode, encode

    try:
        built = decode(data)
    except BadBuild:
        event("refused")
        return
    event("decoded, with records" if built.records else "decoded, no records")
    # Checked by itself: a longer rest taken for the hash would encode back too.
    assert len(built.physical_hash) == 32
    assert encode(built) == data


# --- the port's frames (gregoreo/facts/docs/port.md) ----------------------------------
#
# The vectors (tests/vectors/port/) hold the page's bytes; here the two directions
# are held against each other and against the reference (tests/port_reference.py), on
# frames and damage nobody thought of.

# Text whose UTF-8 is of every length, and what a cut or a tidy-up would change.
_PORT_TEXT = st.sampled_from(["", "__name__", "up", "a", "é", "€", "😀", "\0", "\u2028"]) | st.text(
    max_size=12
)
_PORT_LABELS = st.lists(st.tuples(_PORT_TEXT, _PORT_TEXT), max_size=4).map(tuple)
_PORT_U32 = st.sampled_from([0, 1, 2**31, 2**32 - 1]) | st.integers(0, 2**32 - 1)
_PORT_U64 = st.sampled_from([0, 1, 2**32, 2**63, 2**64 - 1]) | _U64
_PORT_TIME = st.sampled_from([-(2**63), -1, 0, 2**63 - 1]) | st.integers(-(2**63), 2**63 - 1)
# A NaN by its bits, signalling ones and payloads included: st.floats() draws them too
# rarely to count on.
_PORT_NAN = st.builds(
    lambda sign, payload: struct.unpack(
        "<d", struct.pack("<Q", sign << 63 | 0x7FF << 52 | payload)
    )[0],
    st.integers(0, 1),
    st.sampled_from([1, 2**51, 2**52 - 1]) | st.integers(1, 2**52 - 1),
)
_PORT_VALUE = _PORT_NAN | st.sampled_from([0.0, -0.0, math.inf, -math.inf]) | st.floats()
# A refusal's text at the bound of 256 bytes, which cuts characters of 1 to 4 bytes.
_PORT_REFUSAL_TEXT = _PORT_TEXT | st.builds(
    lambda head, char: "x" * head + char * 4, st.integers(248, 258), st.sampled_from("xé€😀")
)


# Of the reports refused, which rise from 1: near each other, and up to the last there can be.
_PORT_PLACES = st.integers(1, 5) | st.integers(1, 2**32 - 1)


@st.composite
def _port_blocks(draw: st.DrawFn) -> port.Block:
    samples = draw(st.lists(st.tuples(_PORT_VALUE, _PORT_U32), min_size=1, max_size=5))
    values, series = zip(*samples, strict=True)
    return port.Block(draw(_PORT_TIME), draw(_PORT_U32), values, series)


@st.composite
def _port_acknowledged(draw: st.DrawFn) -> port.Acknowledged:
    codes = st.sampled_from(port.RefusalCode)
    refused = [
        port.Refusal(place, draw(codes), draw(_PORT_REFUSAL_TEXT))
        for place in sorted(draw(st.sets(_PORT_PLACES, max_size=4)))
    ]
    # Past the hundredth refusal no text is sent, so some lists go past it.
    if refused and draw(st.integers(0, 3)) == 0:
        count = draw(st.integers(100, 306))
        refused = [
            dataclasses.replace(refused[at % len(refused)], place=1 + at) for at in range(count)
        ]
    series = draw(st.lists(st.tuples(_PORT_U32, _PORT_U32), max_size=4))
    return port.Acknowledged(draw(_PORT_U64), tuple(series), tuple(refused))


@st.composite
def _port_problems(draw: st.DrawFn) -> port.ProblemOpen:
    cause = st.builds(
        QuarantineCause,
        st.dictionaries(_PORT_TEXT, _PORT_TEXT, max_size=3).map(Labels.of),
        _PORT_TIME,
        _PORT_VALUE,
        _PORT_U64,
    )
    fact = draw(_PORT_U64)
    problem = Problem(
        id=fact,
        kind=draw(st.sampled_from(["check_quarantined", "delivery_failed"])),
        subject=draw(_PORT_TEXT),
        since_lsn=fact,
        since_at=draw(_PORT_TIME),
        error=ErrorValue(draw(_PORT_TEXT), draw(_PORT_TEXT)),
        cause=draw(st.none() | cause),
    )
    return port.ProblemOpen(problem, draw(_PORT_U32))


# Up to each bound of the page: 1,024 bytes of a receipt's field, 255 of a
# check's name and version, 128 and 512 characters of an error.
def _port_long(bound: int) -> st.SearchStrategy[str]:
    return st.builds(
        lambda size, fill: fill * (size // len(fill.encode())) + "x" * (size % len(fill.encode())),
        st.integers(bound - 3, bound),
        st.sampled_from("xé€😀"),
    )


@st.composite
def _port_names(draw: st.DrawFn) -> NotificationName:
    name = _PORT_TEXT | _port_long(255)
    groups = st.dictionaries(_PORT_TEXT, _PORT_TEXT, max_size=3).map(Labels.of)
    return NotificationName(draw(name), draw(name), draw(st.none() | groups), draw(_PORT_U64))


@st.composite
def _port_delivered(draw: st.DrawFn) -> port.Frame:
    fields = _PORT_TEXT | _port_long(1_024)
    receipts = st.lists(st.builds(Receipt, fields, fields, fields, fields), max_size=2)
    # 16 are the most, too many for a list to be drawn that long often enough.
    full = st.builds(lambda one: [one] * 16, st.builds(Receipt, fields, fields, fields, fields))
    one = st.builds(ReportedDelivery, _port_names(), _PORT_TIME, (receipts | full).map(tuple))
    return port.ReportedDelivered(tuple(draw(st.lists(one, max_size=3))))


@st.composite
def _port_delivery_failed(draw: st.DrawFn) -> port.Frame:
    error = st.builds(
        ErrorValue,
        _PORT_TEXT | st.sampled_from("x😀").map(lambda char: char * 128),
        _PORT_TEXT | st.sampled_from("x😀").map(lambda char: char * 512),
    )
    one = st.builds(ReportedFailure, _port_names(), _PORT_TIME, error)
    return port.ReportedDeliveryFailed(tuple(draw(st.lists(one, max_size=3))))


# Up to the greatest content of each kind of fact. The bound on their count, and each bound
# passed by one, are in tests/test_port_bundle_frames.py.
@st.composite
def _port_bundles(draw: st.DrawFn) -> port.Frame:
    contents = {
        bundle.Bundle.FactKind.CHECK_DEFINED: _PORT_TEXT
        | _port_long(16_384)
        | st.sampled_from([UP.decode(), "{}"]),
        bundle.Bundle.FactKind.CHECK_REMOVED: _PORT_TEXT | _port_long(255),
    }
    drawn = []
    for kind in draw(st.lists(st.sampled_from(bundle.Bundle.FactKind), max_size=4)):
        content = draw(contents[kind]).encode()
        drawn.append(bundle.Bundle.Report(kind, draw(_PORT_U64), content))
    log_id = draw(st.binary(min_size=16, max_size=16))
    return bundle.Bundle(log_id, draw(_PORT_U64), tuple(drawn))


@st.composite
def _port_accepted(draw: st.DrawFn) -> port.Frame:
    return bundle.Accepted(draw(_PORT_U64), tuple(draw(st.lists(_PORT_U64, max_size=4))))


@st.composite
def _port_refused(draw: st.DrawFn) -> port.Frame:
    refusals = tuple(
        bundle.BundleRefusal(
            place,
            draw(st.sampled_from(port.RefusalCode) | st.integers(0, 2**16 - 1)),
            draw(_PORT_U64),
            draw(_PORT_REFUSAL_TEXT),
        )
        for place in sorted(draw(st.sets(_PORT_PLACES, min_size=1, max_size=4)))
    )
    if draw(st.integers(0, 3)) == 0:
        # Past the hundredth no text is sent, as in ACKNOWLEDGED.
        text = draw(_PORT_REFUSAL_TEXT)
        refusals = tuple(
            bundle.BundleRefusal(place, 16, 0, text)
            for place in range(1, draw(st.integers(100, 103)))
        )
    return bundle.Refused(draw(_PORT_U64), refusals)


_PORT_FRAMES: st.SearchStrategy[port.Frame] = st.one_of(
    _port_bundles(),
    _port_accepted(),
    _port_refused(),
    _port_delivered(),
    _port_delivery_failed(),
    st.builds(port.Samples, st.lists(_port_blocks(), max_size=3).map(tuple)),
    st.builds(
        port.LabelledSamples,
        st.lists(
            st.builds(
                port.LabelledSeries,
                _PORT_LABELS,
                st.lists(st.tuples(_PORT_TIME, _PORT_VALUE), min_size=1, max_size=3).map(tuple),
            ),
            max_size=3,
        ).map(tuple),
    ),
    _port_acknowledged(),
    st.builds(port.StreamEnded, st.integers(0, 2**16 - 1), _PORT_REFUSAL_TEXT),
    _port_problems(),
    st.builds(port.ProblemClosed, _PORT_U64),
    st.builds(Owed.Summary, _PORT_U64, _PORT_U64),
)


def _from_ingest(data: bytes) -> bool:
    return data[4] >= 128


# 500 examples, not the default 100: of 100, none had a text cut or over 100
# refusals (the event() counts below). They cost under a second.
@settings(max_examples=examples(500))
@given(_PORT_FRAMES)
def test_a_port_frame_decodes_to_what_was_encoded(frame: port.Frame) -> None:
    data = port_codec.encode(frame)
    decoded = read(data, from_ingest=_from_ingest(data))
    event(type(frame).__name__)
    if isinstance(frame, port.Acknowledged):
        # What is sent of the texts is the page's: 256 bytes, cut between
        # characters, and none from the 101st refusal on. `errors="ignore"` drops
        # the part of a character that the cut leaves.
        sent = [
            r.text.encode()[:256].decode(errors="ignore") if i < 100 else ""
            for i, r in enumerate(frame.refused)
        ]
        if len(sent) > 100:
            event("over 100 refusals")
        if any(len(r.text.encode()) > 256 for r in frame.refused):
            event("a text cut")
        cut = [dataclasses.replace(r, text=t) for r, t in zip(frame.refused, sent, strict=True)]
        frame = dataclasses.replace(frame, refused=tuple(cut))
    elif isinstance(frame, bundle.Refused):
        told = [
            dataclasses.replace(
                r, text=r.text.encode()[:256].decode(errors="ignore") if i < 100 else ""
            )
            for i, r in enumerate(frame.refusals)
        ]
        event(f"a bundle's refusals: {'over' if len(told) > 100 else 'up to'} 100")
        frame = dataclasses.replace(frame, refusals=tuple(told))
    assert bits(decoded) == bits(frame)
    assert port_codec.encode(decoded) == data


@settings(max_examples=examples(500))
@given(_PORT_FRAMES)
def test_the_codec_and_the_reference_write_the_same_bytes(frame: port.Frame) -> None:
    # `agreed` holds the meaning the reference reads to the frame the codec reads, and the
    # bytes each of them writes for it to these.
    data = port_codec.encode(frame)
    event(type(frame).__name__)
    read = agreed(data, from_ingest=_from_ingest(data))
    assert isinstance(read, tuple)
    assert read[1] == len(data)


_PORT_KINDS = [1, 2, 3, 4, 5, 128, 129, 130, 131, 132, 133, 134]


@st.composite
def _damaged_port_frames(draw: st.DrawFn) -> bytes:
    """A whole frame with one kind of damage: its LENGTH is true and its padding
    zeros, but where the damage is there, so that the fault is met where it lies."""
    data = port_codec.encode(draw(_PORT_FRAMES))
    [length] = struct.unpack_from("<I", data)
    kind, body = data[4], bytearray(data[8 : 8 + length])
    how = draw(st.sampled_from(["count", "bytes", "cut", "longer", "another kind", "around"]))
    event(f"port damage: {how}")
    if how == "around":
        damaged = bytearray(data)
        # The bytes after KIND, or the padding if there is any.
        places = [5, 6, 7, *range(8 + length, len(data))]
        damaged[draw(st.sampled_from(places))] ^= draw(st.integers(1, 255))
        return bytes(damaged)
    if how == "count" and length >= 4:
        # Over any four bytes, as a count may start at any of them after a string.
        at = draw(st.integers(0, length - 4))
        body[at : at + 4] = struct.pack("<I", draw(_HOSTILE_U32 | st.integers(0, 5)))
    elif how == "bytes" and body:
        for _ in range(draw(st.integers(1, 3))):
            body[draw(st.integers(0, length - 1))] = draw(st.integers(0, 255))
    elif how == "cut":
        del body[draw(st.integers(0, length)) :]
    elif how == "longer":
        body += draw(st.binary(min_size=1, max_size=24) | st.just(bytes(8)))
    elif how == "another kind":
        kind = draw(st.sampled_from(_PORT_KINDS))
    return framed(kind, bytes(body))


@st.composite
def _any_port_frames(draw: st.DrawFn) -> bytes:
    kind = draw(st.sampled_from(_PORT_KINDS) | st.integers(0, 255))
    return framed(kind, draw(st.binary(max_size=96)))


@settings(max_examples=examples(500))
@given(_damaged_port_frames() | _any_port_frames())
def test_any_bytes_as_a_port_frame_decode_exactly_or_are_a_bad_frame(data: bytes) -> None:
    try:
        frame = read(data, from_ingest=_from_ingest(data))
    except port.BadFrame as refused:
        event(f"refused with code {int(refused.code)}")
        return
    event(f"decoded: {type(frame).__name__}")
    if isinstance(frame, port.ProblemOpen) and frame.problem.kind == "unknown":
        # An ABOUT of a later version is still an open problem, but its number is
        # not kept, so it cannot be written back.
        event("a problem about something unknown")
        return
    assert port_codec.encode(frame) == data


@st.composite
def _hostile_reports(draw: st.DrawFn) -> tuple[bytes, bool]:
    """A frame of DELIVERED or DELIVERY_FAILED put together from the page, and whether it
    keeps to it. Each fact may have one of the page's own faults, or none: random damage
    seldom meets one, as it breaks the bytes around it first."""
    kind = draw(st.sampled_from([2, 3]))
    names: dict[str, Callable[[], bytes]] = {
        "about": lambda: reports.notification(about=draw(st.integers(2, 255))),
        "a group on a removed check": lambda: reports.notification(
            about=1, group=reports.labels(draw(st.sampled_from([(), (("a", "b"),)])))
        ),
        "a group not in order": lambda: reports.notification(
            group=reports.labels(draw(st.sampled_from([(("b", ""), ("a", "")), (("a", ""),) * 2])))
        ),
        "check": lambda: reports.notification(check="x" * draw(st.integers(256, 300))),
        "version": lambda: reports.notification(version="é" * draw(st.integers(128, 150))),
        "not text": lambda: reports.notification(
            check=draw(st.sampled_from([b"\xff", b"\xc3", b"\xed\xa0\x80"]))
        ),
    }
    after = {
        2: ["17 receipts", "a long field"],
        3: ["a long type", "a long message"],
    }[kind]
    drawn, sound = [], True
    for _ in range(draw(st.integers(1, 3))):
        fault = draw(st.sampled_from(["none", "none", "none", *names, *after]))
        if fault != "none":
            event(f"a report with a fault: {fault}")
            sound = False
        name = names[fault]() if fault in names else reports.notification()
        if kind == 2:
            receipts = [["r", "c", "t", ""]] * (17 if fault == "17 receipts" else 2)
            if fault == "a long field":
                fields = [""] * 4
                fields[draw(st.integers(0, 3))] = draw(st.sampled_from(["x" * 1_025, "é" * 513]))
                receipts = [*receipts, fields]
            drawn.append(reports.delivered(name, receipts))
        else:
            drawn.append(
                reports.failed(
                    name,
                    "x" * (129 if fault == "a long type" else 128),
                    "é" * (513 if fault == "a long message" else 512),
                )
            )
    return framed(kind, reports.body(*drawn)), sound


@settings(max_examples=examples(300))
@given(_hostile_reports())
def test_a_report_with_a_fault_of_the_page_s_is_a_bad_body(drawn: tuple[bytes, bool]) -> None:
    data, sound = drawn
    if sound:
        assert port_codec.encode(read(data)) == data
        return
    with pytest.raises(port.BadFrame) as refused:
        read(data)
    assert refused.value.code == 4


@st.composite
def _hostile_bundles(draw: st.DrawFn) -> tuple[bytes, int | None]:
    """A BUNDLE put together from the page, and the code it ends the stream with, None for a
    sound one. It has faults of the page's own, each in a place where random damage seldom
    puts one, and numbers at the edges of a `u64`, which are no fault: the first fault met
    gives the code."""
    faults: dict[str, tuple[int, Callable[[], bytes]]] = {
        "a kind nobody knows": (
            2,
            lambda: (
                bytes([draw(st.just(0) | st.integers(3, 255))])
                + port_bundles.removed()[1 : draw(st.sampled_from([1, 5, None]))]
            ),
        ),
        "a definition too long": (
            4,
            lambda: port_bundles.defined("x" * draw(st.integers(16_385, 16_390))),
        ),
        "a name too long": (
            4,
            lambda: port_bundles.removed(draw(st.sampled_from(["x" * 256, "é" * 128]))),
        ),
        "not text": (
            4,
            lambda: draw(st.sampled_from([port_bundles.defined, port_bundles.removed]))(
                draw(st.sampled_from([b"\xff", b"\xc3", b"\xed\xa0\x80"]))
            ),
        ),
        "a length past the end": (
            4,
            lambda: struct.pack("<BQH", draw(st.sampled_from([1, 2])), 0, 0xFFFF) + b"abc",
        ),
    }
    code: int | None = None
    drawn = []
    for _ in range(draw(st.integers(0, 3))):
        fault = draw(st.sampled_from(["none", "none", *faults]))
        if fault == "none":
            of = draw(st.sampled_from([port_bundles.defined, port_bundles.removed]))
            drawn.append(of(draw(_PORT_TEXT), replaces=draw(_PORT_U64)))
            continue
        event(f"a bundle with a fault: {fault}")
        its, made = faults[fault]
        drawn.append(made())
        code = code or its
    count = len(drawn)
    how = draw(st.sampled_from(["true", "true", "true", "over", "under", "hostile"]))
    if how == "over":
        # The last report is asked for only when those before it are sound.
        count, code = count + 1, code or 4
    elif how == "under" and drawn and code is None:
        count, code = count - 1, 4
    elif how == "hostile":
        count, code = draw(st.sampled_from([4_097, 2**29, 2**31, 2**32 - 1])), 4
    event(f"a bundle's count: {how}")
    body = port_bundles.bundled(
        *drawn,
        log_id=draw(st.binary(min_size=16, max_size=16)),
        read_up_to=draw(_PORT_U64),
        count=count,
    )
    return framed(5, body), code


@settings(max_examples=examples(300))
@given(_hostile_bundles())
def test_a_bundle_ends_the_stream_with_the_code_of_its_first_fault(
    drawn: tuple[bytes, int | None],
) -> None:
    data, code = drawn
    event(f"a bundle ends with: {code}")
    read = agreed(data, from_ingest=False)
    if code is None:
        assert isinstance(read, tuple)
    else:
        assert read == code


@settings(max_examples=examples(500))
@given(_damaged_port_frames() | _any_port_frames())
def test_the_codec_and_the_reference_refuse_the_same_bytes(data: bytes) -> None:
    read = agreed(data, from_ingest=_from_ingest(data))
    event("read by both" if isinstance(read, tuple) else f"refused by both with code {read}")


@given(st.binary(min_size=8, max_size=8), st.booleans())
def test_any_eight_bytes_are_a_head_or_a_bad_frame(first: bytes, from_ingest: bool) -> None:  # noqa: FBT001 (drawn)
    try:
        head = port_codec.head(first, from_ingest=from_ingest)
    except port.BadFrame:
        return
    assert first == struct.pack("<IB3x", head.length, head.kind)
    assert head.length <= 262_144
    assert (head.length + head.padding) % 8 == 0
    assert 0 <= head.padding < 8


@given(
    st.binary(max_size=12)
    | st.builds(
        lambda version, rest: b"GREG" + bytes([version]) + rest,
        st.integers(0, 3),
        st.binary(min_size=3, max_size=3),
    )
)
@example(b"GREG\1\0\0\0")
def test_only_the_opening_is_an_opening(data: bytes) -> None:
    if data == b"GREG\1\0\0\0":
        port_codec.check_opening(data)
        return
    with pytest.raises(port.BadFrame) as refused:
        port_codec.check_opening(data)
    assert refused.value.code == 1


# --- a check's definition: its bytes, its record, its audit entry -------------------


@settings(max_examples=examples(500))
@given(hostile_definitions())
def test_any_bytes_as_a_definition_are_a_check_or_refused(drawn: tuple[str, bytes]) -> None:
    from gregoreo.facts.domain.checks.definition import InvalidDefinition, canonical, check_of

    fault, data = drawn
    try:
        check = check_of(data)
    except InvalidDefinition:
        event(f"a definition with {fault}: refused")
        return
    event(f"a definition with {fault}: a check")
    assert canonical(check) == data


# A sound definition as its bytes: of the semantics implemented, or of others, with keys
# nobody here knows.
_OTHER_MEMBERS = st.dictionaries(
    st.sampled_from(["a", "group", "operators", "zone"]),
    st.sampled_from(
        [
            b"null",
            b"true",
            b"false",
            b"0",
            b"-0.0",
            b"-7",
            b"0.9",
            b'""',
            b"[]",
            b"{}",
            b'[{"op":"rate"},[1]]',
        ]
    ),
    max_size=3,
)
_STORED = st.one_of(
    SOUND.map(lambda drawn: written(drawn.members())),
    st.builds(
        lambda drawn, more, number: written(
            sorted({**dict(drawn.members()), **more, "semantics": b"%d" % number}.items())
        ),
        SOUND,
        _OTHER_MEMBERS,
        st.integers(2, 2**70),
    ),
)


@given(_STORED, _I64, _U64, st.data())
def test_a_stored_definition_decodes_to_what_was_encoded(
    definition: bytes, at: int, lsn: int, data: st.DataObject
) -> None:
    from gregoreo.facts.domain.audit import CheckDefinedEntry
    from gregoreo.facts.infrastructure.bundle_codec import decode_stored, encode_stored

    cited = data.draw(_cited(lsn))
    event(f"a stored definition that cites {len(cited)}")
    fact = Recorded(lsn, CheckDefined.of(definition, at), context=cited)
    payload = encode_stored(fact)
    assert payload == bundle_bytes.stored_of(definition, at, *cited)
    assert decode_stored(lsn, payload) == fact
    entry = CheckDefinedEntry(lsn, fact.event, cited)
    assert encode_write([entry]) == bundle_bytes.entry_of(lsn, payload)
    assert decode_write(bundle_bytes.entry_of(lsn, payload)) == [entry]


@given(st.data())
def test_a_valid_audit_write_with_definitions_round_trips(data: st.DataObject) -> None:
    from gregoreo.facts.domain.audit import CheckDefinedEntry

    entries: list[AuditEntry] = data.draw(st.lists(_AUDIT_ENTRIES | _phase_entries(), max_size=3))
    for _ in range(data.draw(st.integers(1, 2))):
        fact = CheckDefined.of(data.draw(_STORED), data.draw(_I64))
        place = data.draw(st.integers(0, len(entries)))
        lsn = data.draw(_U64)
        cited = data.draw(_cited(lsn))
        event(f"an audit write with a definition that cites {len(cited)}")
        entries.insert(place, CheckDefinedEntry(lsn, fact, cited))
    chunks = [decode_audit_record(r) for r in write_records(entries)]
    assert decode_write(b"".join(c for _, c in chunks)) == entries


@st.composite
def _stored_definitions(draw: st.DrawFn) -> tuple[str, bytes]:
    """What was done, and a stored definition after it: a definition with a fault of
    its own under a right LENGTH, or a sound one in stored bytes that are broken. Half of
    them replace the definition at an LSN near `_LSN`, or far from it."""
    how = draw(
        st.sampled_from(
            [
                "the definition's own",
                "other semantics",
                "length",
                "signature",
                "cited",
                "cut",
                "bytes after",
                "flip",
                "random",
            ]
        )
    )
    if how == "random":
        return how, draw(st.binary(max_size=200))
    cited = draw(_cited(_LSN))
    if how == "other semantics":
        members = {**dict(draw(SOUND).members()), **draw(_OTHER_MEMBERS)}
        numbers = [b"2", b"3", b"10", b"18446744073709551616", b"0", b"-1", b"1.0", b"null"]
        members["semantics"] = draw(st.sampled_from(numbers))
        fault = draw(st.sampled_from([*FAULTS, "none"]))
        ordered = sorted(members.items())
        definition = written(ordered) if fault == "none" else FAULTS[fault](draw, ordered)
        how = f"other semantics: {fault}"
        return how, bundle_bytes.stored_of(definition[:65_535], draw(_I64), *cited)
    fault, definition = draw(hostile_definitions())
    if how == "the definition's own" and len(definition) < 65_536:
        stored = bundle_bytes.stored_of(definition, draw(_I64), *cited)
        return f"the definition's own: {fault}", stored
    sound = written(draw(SOUND).members())
    data = bytearray(bundle_bytes.stored_of(sound, draw(_I64), *cited))
    match how:
        case "length":
            off = draw(st.sampled_from([-256, -1, 1, 256]) | st.integers(-(2**16), 2**16))
            said = (len(sound) + off) % 65_536
            return how, bundle_bytes.stored_of(sound, 0, *cited, length=said)
        case "signature":
            data[0] = draw(st.sampled_from([0, 1, 2]) | st.integers(0, 255))
        case "cited":
            lsn = draw(st.sampled_from([0, _LSN - 1, _LSN, _LSN + 1, 2**63, 2**64 - 1]))
            return how, bundle_bytes.stored_of(sound, 0, lsn)
        case "cut":
            del data[draw(st.integers(0, len(data) - 1)) :]
        case "flip":
            data[draw(st.integers(0, len(data) - 1))] ^= 1 << draw(st.integers(0, 7))
        case _:  # "bytes after", and a definition that no LENGTH can say
            data += draw(st.binary(min_size=1, max_size=3))
            how = "bytes after"
    return how, bytes(data)


@settings(max_examples=examples(500))
@given(_stored_definitions())
def test_any_bytes_as_a_stored_definition_decode_exactly_or_are_corruption(
    drawn: tuple[str, bytes],
) -> None:
    from gregoreo.facts.domain.audit import CheckDefinedEntry
    from gregoreo.facts.infrastructure.bundle_codec import decode_stored, encode_stored

    how, payload = drawn
    told = bundle_bytes.told_by_stored(_LSN, payload)
    event(f"a stored definition, {how}: {'refused' if told is None else 'read'}")
    if told is None:
        with pytest.raises(ValueError):  # noqa: PT011 (any of them, but no other type)
            decode_stored(_LSN, payload)
        with pytest.raises(WALCorrupted):
            decode_write(bundle_bytes.entry_of(_LSN, payload))
        return
    at, definition, cited = told
    event(f"a stored definition read, that cites {len(cited)}")
    fact = Recorded(_LSN, CheckDefined.of(definition, at), context=cited)
    assert decode_stored(_LSN, payload) == fact
    assert encode_stored(fact) == payload
    entry = CheckDefinedEntry(_LSN, fact.event, cited)
    assert decode_write(bundle_bytes.entry_of(_LSN, payload)) == [entry]


# --- the record of a bundle, and the causes its facts name -------------------------------

_BEFORE = st.sampled_from([1, 2, 255, 256, 2**32, 2**63, 2**64 - 1]) | st.integers(1, 2**64 - 1)
_LEAST = b'{"name":"a","semantics":2}'


class _DrawnFact(NamedTuple):
    definition: bytes | None  # None: a removal
    check: str
    version: str
    before: tuple[int, ...]  # how many bytes before its record what it cites begins

    @property
    def name(self) -> str:
        """The check it is about."""
        return bundle_bytes.name_of(self.definition or (self.check, self.version))

    def backs(self, into: int) -> tuple[int, ...]:
        """The distances of the fact that begins `into` bytes into its record."""
        return tuple(min(into + one, 2**64 - 1) for one in self.before)

    def written(self, *backs: int) -> bytes:
        if self.definition is not None:
            return bundle_bytes.definition_of(self.definition, *backs)
        return bundle_bytes.removal_of(*backs, check=self.check, version=self.version)


def _laid(drawn: Sequence[_DrawnFact]) -> list[tuple[int, bytes]]:
    """Each fact, and how far into the record it begins."""
    laid, into = [], bundle_bytes.FIRST
    for one in drawn:
        laid.append((into, one.written(*one.backs(into))))
        into += len(laid[-1][1])
    return laid


@st.composite
def _drawn_facts(draw: st.DrawFn, before: st.SearchStrategy[int] | None) -> _DrawnFact:
    """A fact that cites something `before` its record; None: there is nothing."""
    if before is not None and draw(st.booleans()):
        return _DrawnFact(None, draw(_TEXT), draw(_TEXT), (draw(before),))
    cited = (draw(before),) if before is not None and draw(st.booleans()) else ()
    return _DrawnFact(draw(st.just(_LEAST) | _STORED), "", "", cited)


def _bundles(
    before: st.SearchStrategy[int] | None, max_size: int
) -> st.SearchStrategy[list[_DrawnFact]]:
    """Facts of one record: each about a check of its own."""
    return st.lists(_drawn_facts(before), min_size=1, max_size=max_size, unique_by=lambda f: f.name)


@given(_bundles(_BEFORE, 5), _I64)
def test_a_bundle_record_decodes_to_what_was_encoded(drawn: list[_DrawnFact], at: int) -> None:
    from gregoreo.facts.infrastructure.bundle_codec import encode_bundle

    lsn = 2**64  # so that every distance a u64 holds is one into the log
    laid, facts = _laid(drawn), []
    for one, (into, _) in zip(drawn, laid, strict=True):
        fact = (
            CheckRemoved(one.check, one.version, at)
            if one.definition is None
            else CheckDefined.of(one.definition, at)
        )
        own = lsn + into
        facts.append((own, fact, tuple(own - back for back in one.backs(into))))
    payload = bundle_bytes.payload_of(*(raw for _, raw in laid), at=at)
    assert encode_bundle(lsn, at, [(fact, cited) for _, fact, cited in facts]) == payload
    assert list(decode_record(lsn, RecordType.BUNDLE, payload)) == [
        Recorded(own, fact, context=cited) for own, fact, cited in facts
    ]


_FAULTS_OF_A_BUNDLE = [
    "no fact",
    "a check twice",
    "the greatest count",
    "a count one over",
    "a count one under",
    "kind",
    "signature",
    "a role too few",
    "a role too many",
    "a distance of 0",
    "a distance into its own record",
    "a distance past the log's start",
    "a distance of 2^63",
    "a distance of 2^64 - 1",
    "a length of 65,535 and 3 bytes",
    "length",
    "a lone surrogate",
    "no UTF-8",
    "the definition's own",
    "cut",
    "bytes after",
    "flip",
    "random",
    "none",
]


@st.composite
def _bundle_payloads(draw: st.DrawFn) -> tuple[str, int, bytes]:
    """What was done, the LSN of the record, and its payload after it: sound facts, and one
    field of one of them hostile."""
    how = draw(st.sampled_from(_FAULTS_OF_A_BUNDLE))
    lsn = draw(st.sampled_from([0, 1, _LSN, 2**62]) | st.integers(0, 2**62))
    if how == "random":
        return how, lsn, draw(st.binary(max_size=80))
    before = st.just(1) | st.integers(1, lsn) if lsn else None  # before LSN 0 is nothing
    drawn = draw(_bundles(before, 4))
    if how == "a check twice":
        twin = draw(st.sampled_from(drawn))
        if before is not None and (twin.definition is None or draw(st.booleans())):
            twin = _DrawnFact(None, twin.name, draw(_TEXT), (draw(before),))
        drawn.insert(draw(st.integers(0, len(drawn))), twin)
    laid = _laid(drawn)
    facts = [raw for _, raw in laid]
    place = draw(st.integers(0, len(facts) - 1))
    one, into = drawn[place], laid[place][0]
    own = lsn + into
    back = into + (draw(before) if before is not None else 0)
    count = len(facts)

    def _as(check: str | bytes) -> bytes:
        return bundle_bytes.removal_of(back, check=check, version=one.version)

    def _citing(back: int) -> bytes:
        return one.written(back)

    match how:
        case "no fact":
            count, facts = 0, draw(st.sampled_from([[], facts]))
        case "the greatest count":
            count = 2**32 - 1
        case "a count one over":
            count += 1
        case "a count one under":
            count -= 1
        case "kind":
            kind = draw(st.sampled_from([0, 3, 255]) | st.integers(3, 255))
            facts[place] = bytes([kind]) + facts[place][1:]
        case "signature":
            code = draw(st.integers(2, 255) if one.definition is not None else st.integers(1, 255))
            facts[place] = facts[place][:1] + bytes([code]) + facts[place][2:]
        case "a role too few":
            # What is left says a role that is not there; the bytes after it are read as one.
            facts[place] = _citing(back)[:2] + _citing(back)[10:]
        case "a role too many":
            head, rest = facts[place][:2], facts[place][2:]
            facts[place] = head + struct.pack("<Q", back) + rest
        case "a distance of 0":
            facts[place] = _citing(0)
        case "a distance into its own record":
            # To the record, to its first fact (itself, if it is that one), or to any byte.
            to = st.sampled_from([into, into - bundle_bytes.FIRST]) | st.integers(1, into)
            facts[place] = _citing(draw(to))
        case "a distance past the log's start":
            facts[place] = _citing(own + draw(st.just(1) | st.integers(1, 2**32)))
        case "a distance of 2^63":
            facts[place] = _citing(2**63)
        case "a distance of 2^64 - 1":
            facts[place] = _citing(2**64 - 1)
        case "a length of 65,535 and 3 bytes":
            facts[-1] = b"\1\0\xff\xff" + draw(st.binary(min_size=3, max_size=3))
        case "length":
            off = draw(st.sampled_from([-256, -1, 1, 256]))
            sound = written(draw(SOUND).members())
            facts[place] = bundle_bytes.definition_of(sound, length=(len(sound) + off) % 65_536)
        case "a lone surrogate":
            facts[place] = _as(b"\xed\xa0\x80")
        case "no UTF-8":
            facts[place] = _as(draw(st.sampled_from([b"\xff", b"\xc0\x80", b"\xc3"])))
        case "the definition's own":
            fault, definition = draw(hostile_definitions())
            facts[place] = bundle_bytes.definition_of(definition[:65_535], *one.backs(into))
            how = f"the definition's own: {fault}"
        case _:
            pass
    data = bytearray(bundle_bytes.payload_of(*facts, at=draw(_I64), count=count))
    match how:
        case "cut":
            del data[draw(st.integers(0, len(data) - 1)) :]
        case "bytes after":
            data += draw(st.binary(min_size=1, max_size=9))
        case "flip":
            data[draw(st.integers(0, len(data) - 1))] ^= 1 << draw(st.integers(0, 7))
        case _:
            pass
    return how, lsn, bytes(data)


_ALWAYS_REFUSED_BUNDLES = {
    "no fact",
    "a check twice",
    "the greatest count",
    "a count one over",
    "a count one under",
    "kind",
    "signature",
    "a distance of 0",
    "a distance into its own record",
    "a distance past the log's start",
    "a distance of 2^63",
    "a distance of 2^64 - 1",
    "a length of 65,535 and 3 bytes",
    "a lone surrogate",
    "no UTF-8",
    "cut",
    "bytes after",
}


@settings(max_examples=examples(1000))
@given(_bundle_payloads())
def test_any_bytes_as_a_bundle_record_decode_exactly_or_are_corruption(
    drawn: tuple[str, int, bytes],
) -> None:
    how, lsn, payload = drawn
    refused = bundle_bytes.told_by(lsn, payload) is None
    event(f"a BUNDLE payload, {how}: {'refused' if refused else 'read'}")
    if how in _ALWAYS_REFUSED_BUNDLES | {"none"}:  # what the strategy says it did, it did
        assert refused == (how != "none")
    if refused:
        with pytest.raises(WALCorrupted):
            list(decode_record(lsn, RecordType.BUNDLE, payload))
        return
    found = list(decode_record(lsn, RecordType.BUNDLE, payload))
    if any(entry.context for entry in found):
        event("a BUNDLE payload read, with a fact that cites another")
    _bundle_as_told(lsn, payload, found)
