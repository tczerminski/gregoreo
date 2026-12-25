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

Body: LSN, CONFIG, CHECKS, LAST_TIMESTAMPS (each with its series'
newest sample, if held), OPEN_ALERTS, OWED, SCRAPERS_CONFIG, SCRAPING_LEADERS,
PROBLEMS, MANIFEST, DEFINITIONS. Every collection is a u32 count and its items, written
sorted (owed: in the order of sending; the manifest: oldest segment first), and
the decoder refuses anything unsorted or duplicated, so decoding is exact:
what decodes encodes back to the same payloads.
"""

import itertools
import math
import struct
import zlib
from collections.abc import Callable, Sequence
from typing import Any

from gregoreo.facts.domain import (
    CheckDefined,
    CheckQuarantined,
    ConfigApplied,
    DeliveryFailed,
    Labels,
    Recorded,
    Sample,
    SeriesId,
)
from gregoreo.facts.domain.checks.base import (
    CODE_STATE,
    STATE_CODE,
    Alert,
    AlertTransition,
    Cause,
    CheckRemoved,
    Notification,
)
from gregoreo.facts.domain.checks.kinds import CAUSE_CODE, CODE_CAUSE
from gregoreo.facts.domain.delivery import NotificationName
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.problems import Opening
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure.check_fact_codec import (
    decode_check_defined,
    encode_check_defined,
)
from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    decode_delivery_failed,
    decode_quarantine_at,
    decode_scrapers_config,
    encode_check_quarantined,
    encode_delivery_failed,
    encode_scrapers_config,
)
from gregoreo.facts.infrastructure.wal import MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import (
    decode_labels,
    decode_str,
    encode_labels,
    encode_str,
)

# 2 since the scraping section (docs/adr/0034), 3 since the problems section
# (docs/adr/0038), 4 since the newest samples and the manifest
# (docs/adr/0042), 5 since a series state holds COUNT, the samples in its
# running window (checks/series_phase_machine.py), 6 since a check's decisions are
# entries of their sample's EVENTS record (decision_codec.py), 7 since a
# Delivered names its notifications: record type 28, here no position after the
# LSN, and what is owed in the order of sending (docs/adr/0082), 8 since the
# definitions section (docs/adr/0085). 5 and 6
# change no section of this codec: a check's state is bytes its own codec
# writes inside the check section. Why bump on every format change, these two
# included: an older snapshot is then refused by its number, plainly.
# Options were appending a section (an older body would be refused as one
# that stops short of it) or, for these changes, no bump (a version 4
# series state would be refused as the wrong size, as damage to one
# check's section; a version 5 log would replay with every decision decided
# but not recorded, as if every check were nondeterministic: format changes
# misnamed as damage). The snapshot carries the log's number because the log
# has none of its own; a FORMAT field in each segment's header would be a
# second number for one job. No reader of an older version is kept (no
# legacy formats, the project's rule); nothing is deployed, so no log with
# one is meant to exist.
_VERSION = 8
_HEAD = struct.Struct("<BQI")  # VERSION|BODY_LENGTH|BODY_CRC32
_COUNT = struct.Struct("<I")
_FLAG = struct.Struct("<B")
_AT = struct.Struct("<q")
_U64 = struct.Struct("<Q")
_I64 = struct.Struct("<q")
# LAST_TIMESTAMPS: per series, ascending, SERIES_ID|TIMESTAMP|HAS_SAMPLE,
# then VALUE_BITS|LSN when HAS_SAMPLE is 1: its newest sample still held, and
# the LSN it was written at (docs/adr/0042, "Each series' newest sample in
# the snapshot"). The sample's time is TIMESTAMP: the registry's newest held
# sample is always at its series' newest time, so one time serves both, and
# the encoder refuses a sample anywhere else. Options were a section of its
# own keyed by series again (8 bytes more per series, and a second sorted
# list to check against the first) or this: 1 byte per series and 16 more
# per held sample, 17 for a series that holds one.
# VALUE_BITS is the value's IEEE 754 bits ("<d" packs exactly those bytes):
# a value is kept as written, NaN payloads, -0.0 and the infinities
# included, so `latest` answers after a restart with the bits it had live.
_STAMP = struct.Struct("<QQB")  # SERIES_ID|TIMESTAMP|HAS_SAMPLE
_HELD = struct.Struct("<dQ")  # VALUE_BITS|LSN
# SCRAPERS_CONFIG: event_log.encode_scrapers_config's bytes, as in a SCRAPERS_CONFIG_APPLIED
# record (one format). SCRAPING_LEADERS: COUNT, then per cluster, ascending by
# name: CLUSTER, LEADER (strings) and LAST_SEEN, a sample timestamp (u64).
_LAST_SEEN = struct.Struct("<Q")
_DECIDED = struct.Struct("<qB")  # LSN|STATE (after the identity and the group)
# KIND, CHECK, VERSION, then for an alert's decision: GROUP (labels), then
# FROM|TO|CAUSE|LSN|TIMESTAMP|SERIES_ID|HAS_VALUE|VALUE, then the series'
# LABELS; for a removal just LSN. CAUSE is CAUSE_CODE's (checks/base.py).
# Decisions of CONFIG (an announcement) and SERIES_DROPPED (a closing by a
# drop, docs/adr/0030) carry no value: HAS_VALUE 0 and VALUE 0.0, one
# encoding, as SeriesState's optional fields are.
_ALERT = struct.Struct("<BBBqQQBd")
# PROBLEMS: COUNT, then per open problem, ascending by LSN: LSN u64 (of the
# fact that opened it) | RTYPE u8 | LENGTH u32, then the fact's payload as
# its record holds it. RTYPE is the record's type (CHECK_QUARANTINED or
# DELIVERY_FAILED): one vocabulary and one layout for a fact, in a record
# or a snapshot. Options were a layout of the problem's own (a second
# encoding of the same fact, to keep in step with the first) or this.
_PROBLEM = struct.Struct("<QBI")
# MANIFEST: COUNT, then per closed segment, oldest first and
# contiguous (one's END the next's START), START|END|CHAIN_HASH|FORM|
# PHYSICAL_HASH|HAS_NEWEST|NEWEST|SIZE. FORM 0 is a `.seg`, 1 a `.col`
# (docs/adr/0040). A `.seg` has no physical hash: 32 zero bytes. No newest
# sample time: HAS_NEWEST 0 and NEWEST 0. One encoding per entry, so the
# decoder refuses any other and decoding stays exact.
# Options were a manifest record of its own in the segment head (a second
# frame for recovery to find and check beside the snapshot, though the
# manifest is derived state at the snapshot's LSN like every other section)
# or a section here, inside the snapshot's CRC and its canonical cut. And
# SIZE for a `.seg` too, though it is END - START by construction (a `.seg`
# holds exactly its records' bytes, segments.base_of): omitting it would
# save 8 bytes per entry but make the entry's shape depend on its form, and
# keeping it gives the decoder one more redundancy to check (a SIZE that
# disagrees is corruption), for a few hundred bytes per snapshot.
_MANIFEST_ENTRY = struct.Struct("<QQ32sB32sBQQ")
_SEG_FORM, _COL_FORM = 0, 1
_NO_HASH = bytes(32)
# DEFINITIONS, the last section: COUNT, then per definition in force, ascending by
# identity: LSN u64 (of its record) | LENGTH u32, then the payload its CHECK_DEFINED
# record holds, as a problem's fact is held. The identity is read from the definition.
_DEFINITION = struct.Struct("<QI")
_ALERT_KIND, _REMOVED_KIND = 0, 1
_ZERO = struct.pack("<d", 0.0)


def encode(snapshot: Snapshot) -> list[bytes]:
    """Payloads of the snapshot; ValueError if it can't be encoded (a number out of range)."""

    def _check_newest_samples() -> None:
        # The encoder refuses what the decoder would (a sample after the
        # snapshot) or could not even write (a sample off its series' time,
        # which the layout has no place for), so that what encodes decodes back
        # to itself. A sample with no series in LAST_TIMESTAMPS has no row.
        for series_id, (sample, lsn) in snapshot.newest_samples.items():
            if series_id not in snapshot.last_timestamps:
                raise ValueError(f"newest sample of series {series_id}, not in last_timestamps")
            if sample.timestamp != snapshot.last_timestamps[series_id]:
                raise ValueError(
                    f"newest sample of series {series_id} at time {sample.timestamp}, "
                    f"not its series' {snapshot.last_timestamps[series_id]}"
                )
            if lsn >= snapshot.lsn:
                raise ValueError(
                    f"newest sample at LSN {lsn} not below its snapshot's {snapshot.lsn}"
                )

    def _encode_problem(event: CheckQuarantined | DeliveryFailed) -> tuple[int, bytes]:
        match event:
            case CheckQuarantined():
                return RecordType.CHECK_QUARANTINED, encode_check_quarantined(event)
            case DeliveryFailed():
                return RecordType.DELIVERY_FAILED, encode_delivery_failed(event)
        raise ValueError(f"not a fact that opens a problem: {event!r}")

    def _encode_config() -> bytes:
        if snapshot.config is None:
            return _FLAG.pack(0)
        return b"".join(
            (
                _FLAG.pack(1),
                encode_str(snapshot.config.sha),
                _AT.pack(snapshot.config.at),
                _COUNT.pack(len(snapshot.config.identities)),
                *(encode_str(i) for i in snapshot.config.identities),
            )
        )

    def _encode_notification(n: Notification) -> bytes:
        match n:
            case AlertTransition():
                return b"".join(
                    (
                        _FLAG.pack(_ALERT_KIND),
                        encode_str(n.check),
                        encode_str(n.version),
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
                        encode_str(n.check),
                        encode_str(n.version),
                        _I64.pack(n.lsn),
                    )
                )
        raise ValueError(f"not a notification: {n!r}")

    def _encode_body() -> bytes:
        parts = [_I64.pack(snapshot.lsn), _encode_config()]
        parts.append(_COUNT.pack(len(snapshot.checks)))
        for identity, state in sorted(snapshot.checks.items()):
            parts += [encode_str(identity), _COUNT.pack(len(state)), state]
        _check_newest_samples()
        parts.append(_COUNT.pack(len(snapshot.last_timestamps)))
        for series_id, timestamp in sorted(snapshot.last_timestamps.items()):
            held = snapshot.newest_samples.get(series_id)
            parts.append(_STAMP.pack(series_id, timestamp, held is not None))
            if held is not None:
                sample, lsn = held
                parts.append(_HELD.pack(sample.value, lsn))
        parts.append(_COUNT.pack(len(snapshot.open_alerts.decided)))
        for identity, group, lsn, alert_state in snapshot.open_alerts.decided:
            parts += [
                encode_str(identity),
                encode_labels(group),
                _DECIDED.pack(lsn, STATE_CODE[alert_state]),
            ]
        parts.append(_COUNT.pack(len(snapshot.open_alerts.closed)))
        for identity, lsn in snapshot.open_alerts.closed:
            parts += [encode_str(identity), _I64.pack(lsn)]
        parts.append(_COUNT.pack(len(snapshot.owed)))
        parts += (_encode_notification(n) for n in snapshot.owed)
        _check_owed(snapshot.owed, snapshot.lsn)
        parts += [
            encode_scrapers_config(snapshot.scrapers_config),
            _COUNT.pack(len(snapshot.scraping_leaders)),
        ]
        for cluster, (leader, last_seen) in sorted(snapshot.scraping_leaders.items()):
            parts += [encode_str(cluster), encode_str(leader), _LAST_SEEN.pack(last_seen)]
        parts.append(_COUNT.pack(len(snapshot.problems)))
        for entry in sorted(snapshot.problems, key=lambda entry: entry.lsn):
            rtype, payload = _encode_problem(entry.event)
            parts += [_PROBLEM.pack(entry.lsn, rtype, len(payload)), payload]
        if snapshot.manifest and snapshot.manifest[-1].end > snapshot.lsn:
            raise ValueError(
                f"manifest ends after its snapshot: {snapshot.manifest[-1].end} > {snapshot.lsn}"
            )
        parts += [encode_manifest(snapshot.manifest), _COUNT.pack(len(snapshot.definitions))]
        listed = frozenset(() if snapshot.config is None else snapshot.config.identities)
        for identity, defined in sorted(snapshot.definitions.items()):
            if identity != defined.event.identity or identity not in listed:
                raise ValueError(f"a definition as {identity}, not its own or not in the config")
            if defined.lsn >= snapshot.lsn:
                raise ValueError(
                    f"a definition at LSN {defined.lsn}, its snapshot at {snapshot.lsn}"
                )
            payload = encode_check_defined(defined.event)
            parts += [_DEFINITION.pack(defined.lsn, len(payload)), payload]
        return b"".join(parts)

    try:
        body = _encode_body()
    except struct.error as error:
        raise ValueError(f"snapshot can't be encoded: {error}") from None
    stream = _HEAD.pack(_VERSION, len(body), zlib.crc32(body)) + body
    return [stream[i : i + MAX_PAYLOAD_SIZE] for i in range(0, len(stream), MAX_PAYLOAD_SIZE)]


def decode(payloads: Sequence[bytes]) -> Snapshot:
    """The snapshot `encode` wrote; WALCorrupted for anything else."""

    def _state(code: int) -> Alert.State:
        try:
            return CODE_STATE[code]
        except KeyError:
            raise WALCorrupted(f"unknown state {code}") from None

    for payload in payloads[:-1]:
        if len(payload) != MAX_PAYLOAD_SIZE:
            raise WALCorrupted("snapshot payload cut where the encoder never cuts")
    if not payloads or not 0 < len(payloads[-1]) <= MAX_PAYLOAD_SIZE:
        raise WALCorrupted("snapshot payloads missing or empty")
    stream = b"".join(payloads)
    if len(stream) < _HEAD.size:
        raise WALCorrupted("truncated snapshot")
    version, length, crc = _HEAD.unpack_from(stream)
    if version != _VERSION:
        raise WALCorrupted(f"unknown snapshot version {version}")
    if len(stream) - _HEAD.size != length:
        raise WALCorrupted("snapshot length does not match its payloads")
    if zlib.crc32(stream[_HEAD.size :]) != crc:
        raise WALCorrupted("snapshot checksum mismatch")
    r = _Reader(stream, _HEAD.size)

    def _cause(code: int) -> Cause:
        try:
            return CODE_CAUSE[code]
        except KeyError:
            raise WALCorrupted(f"unknown cause {code}") from None

    def _decode_config() -> ConfigApplied | None:
        (present,) = r.unpack(_FLAG)
        if present == 0:
            return None
        if present != 1:
            raise WALCorrupted("bad config flag in snapshot")
        sha = r.string()
        (at,) = r.unpack(_AT)
        identities = r.items(r.string)
        try:
            return ConfigApplied(sha, tuple(identities), at)
        except ValueError:
            raise WALCorrupted("config identities not sorted or not unique") from None

    # Any: the keys are of several kinds (IDs, names, tuples), compared
    # only with one another.
    def _strictly_ascending(keys: Sequence[Any], what: str) -> None:
        if any(a >= b for a, b in itertools.pairwise(keys)):
            raise WALCorrupted(f"snapshot {what} not sorted or not unique")

    def _decode_notification() -> Notification:
        (kind,) = r.unpack(_FLAG)
        check, version = r.string(), r.string()
        if kind == _REMOVED_KIND:
            return CheckRemoved(check, version, r.unpack(_I64)[0])
        if kind != _ALERT_KIND:
            raise WALCorrupted(f"unknown notification kind {kind}")
        group = r.labels()
        from_code, to_code, cause_code, lsn, timestamp, series_id, has_value, value = r.unpack(
            _ALERT
        )
        # One encoding per decision, so decoding stays exact: a flag is 0 or 1,
        # no value is 0.0, and a value is never NaN (a NaN sample is no sample,
        # it decides nothing: Check.apply).
        if has_value > 1:
            raise WALCorrupted("bad value flag in an owed alert")
        if not has_value and r.data[r.pos - len(_ZERO) : r.pos] != _ZERO:  # VALUE ends _ALERT
            raise WALCorrupted("a value where an owed alert has none")
        if has_value and math.isnan(value):
            raise WALCorrupted("NaN value in an owed alert")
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
            raise WALCorrupted("an owed alert that is not as we write them") from None

    def _decode_problem() -> Recorded[CheckQuarantined] | Recorded[DeliveryFailed]:
        lsn, rtype, length = r.unpack(_PROBLEM)
        payload = r.raw(length)
        match rtype:
            case RecordType.CHECK_QUARANTINED:
                return Recorded(lsn, decode_quarantine_at(lsn, payload))
            case RecordType.DELIVERY_FAILED:
                return Recorded(lsn, decode_delivery_failed(payload))
            case _:
                raise WALCorrupted(f"unknown problem record type {rtype} in a snapshot")

    def _decode_definition() -> Recorded[CheckDefined]:
        written, length = r.unpack(_DEFINITION)
        if written >= lsn:
            raise WALCorrupted(f"a definition written after its snapshot, at LSN {written}")
        return Recorded(written, decode_check_defined(r.raw(length)))

    # The body, in the order `encode` wrote it.
    (lsn,) = r.unpack(_I64)
    config = _decode_config()

    checks = r.items(lambda: (r.string(), r.raw(r.unpack(_COUNT)[0])))
    _strictly_ascending([identity for identity, _ in checks], "checks")

    def stamp() -> tuple[SeriesId, int, tuple[Sample, int] | None]:
        series_id, timestamp, has_sample = r.unpack(_STAMP)
        if has_sample > 1:
            raise WALCorrupted(f"bad newest-sample flag {has_sample} in a snapshot")
        if not has_sample:
            return series_id, timestamp, None
        value, written = r.unpack(_HELD)
        if written >= lsn:
            raise WALCorrupted(f"a newest sample written after its snapshot, at LSN {written}")
        return series_id, timestamp, (Sample(timestamp, value), written)

    timestamps = r.items(stamp)
    _strictly_ascending([series_id for series_id, _, _ in timestamps], "timestamps")

    def decided() -> tuple[str, Labels, int, Alert.State]:
        identity, group = r.string(), r.labels()
        at, code = r.unpack(_DECIDED)
        # An alert is OK or FIRING by its type: a stored 1 has no code and is
        # refused by _state as any unknown one.
        return identity, group, at, _state(code)

    decided_entries = r.items(decided)
    _strictly_ascending([(i, g.pairs) for i, g, *_ in decided_entries], "open alerts")
    closed = r.items(lambda: (r.string(), r.unpack(_I64)[0]))
    _strictly_ascending([identity for identity, _ in closed], "closings")

    owed = tuple(r.items(_decode_notification))
    try:
        _check_owed(owed, lsn)
    except ValueError as error:
        raise WALCorrupted(str(error)) from None

    scrapers_config, r.pos = decode_scrapers_config(r.data, r.pos)
    leaders = r.items(lambda: (r.string(), (r.string(), r.unpack(_LAST_SEEN)[0])))
    _strictly_ascending([cluster for cluster, _ in leaders], "scraping leaders")
    problems = r.items(_decode_problem)
    _strictly_ascending([entry.lsn for entry in problems], "problems")
    if any(entry.lsn >= lsn for entry in problems):
        raise WALCorrupted("a problem opened after its snapshot")
    # Per kind and subject as the projection holds them: one, or of a
    # quarantine two, the second failing earlier than the first (Problems
    # keeps the opening fact and the one that failed earliest). Anything
    # else would not restore to itself, so decoding would not be exact.
    firsts: dict[str | None, Opening] = {}
    seconds: set[str | None] = set()
    for entry in problems:
        key = entry.event.identity if isinstance(entry.event, CheckQuarantined) else None
        first = firsts.setdefault(key, entry)
        if first is entry:
            continue
        # Only quarantines have a key, so only they can fail earlier.
        earlier = (
            isinstance(entry.event, CheckQuarantined)
            and isinstance(first.event, CheckQuarantined)
            and entry.event.failed_lsn < first.event.failed_lsn
        )
        if key is None or key in seconds or not earlier:
            raise WALCorrupted("two open problems of one kind and subject in a snapshot")
        seconds.add(key)
    manifest = _decode_manifest(r)
    if manifest and manifest[-1].end > lsn:
        raise WALCorrupted(f"manifest ends after its snapshot: {manifest[-1].end} > {lsn}")
    defined = r.items(_decode_definition)
    _strictly_ascending([entry.event.identity for entry in defined], "definitions")
    definitions = {entry.event.identity: entry for entry in defined}
    if unlisted := definitions.keys() - (() if config is None else config.identities):
        raise WALCorrupted(f"a definition of {min(unlisted)}, not in its snapshot's config")
    snapshot = Snapshot(
        lsn,
        dict(checks),
        owed,
        OpenAlertsState(tuple(decided_entries), tuple(closed)),
        {SeriesId(series_id): timestamp for series_id, timestamp, _ in timestamps},
        config,
        scrapers_config,
        dict(leaders),
        tuple(problems),
        {SeriesId(series_id): held for series_id, _, held in timestamps if held is not None},
        manifest,
        definitions,
    )
    if r.pos != len(stream):
        raise WALCorrupted("trailing bytes in snapshot")
    return snapshot


def _check_owed(owed: Sequence[Notification], lsn: int) -> None:
    """ValueError unless `owed` is what a snapshot at `lsn` can owe: decided before it, from
    LSN 0 on, each notification once, in the order they are sent in.

    One order, so that one state has one encoding, and a start can feed it to `Owed` as it
    stands. The encoder and the decoder both ask, so that what encodes decodes."""
    orders = [NotificationName.of(n).order for n in owed]
    if any(a >= b for a, b in itertools.pairwise(orders)):
        raise ValueError("notifications owed in a snapshot not sorted or not unique")
    if owed and owed[0].lsn < 0:
        raise ValueError(f"a notification owed from LSN {owed[0].lsn}, below 0")
    if owed and owed[-1].lsn >= lsn:
        raise ValueError(f"a notification owed from LSN {owed[-1].lsn}, its snapshot at {lsn}")


def seg_manifest_entry(
    start: int, end: int, chain_hash: bytes, newest_timestamp: int | None
) -> ManifestEntry:
    """A closed `.seg`'s manifest entry, its size its range (segments.base_of). Here, beside
    the checks that refuse a `.seg` entry of any other size, encoding and decoding. Not on
    `ManifestEntry`: its docstring keeps the medium's rule out of the domain. Not in the log
    either: its reader (LogReader, a segment read) and its writer (`ingest`, one rolled) both
    build the entry, and must build the same."""
    return ManifestEntry(
        start,
        end,
        chain_hash,
        compacted=False,
        physical_hash=None,
        newest_timestamp=newest_timestamp,
        size=end - start,
    )


# --- writing ----------------------------------------------------------------


def encode_manifest(entries: Sequence[ManifestEntry]) -> bytes:
    """The MANIFEST section; ValueError for entries `decode_manifest` would refuse.

    Public, with `decode_manifest`, so the section can be fuzzed on its own;
    `encode` writes it as a section of the snapshot.
    """
    for older, newer in itertools.pairwise(entries):
        if older.end != newer.start:
            raise ValueError(f"manifest entries not contiguous: {older.end} then {newer.start}")
    parts = [_COUNT.pack(len(entries))]
    for e in entries:
        if not e.compacted and e.size != e.end - e.start:
            raise ValueError(f"a .seg of size {e.size}, not end - start {e.end - e.start}")
        try:
            parts.append(
                _MANIFEST_ENTRY.pack(
                    e.start,
                    e.end,
                    e.chain_hash,
                    _COL_FORM if e.compacted else _SEG_FORM,
                    e.physical_hash or _NO_HASH,
                    e.newest_timestamp is not None,
                    e.newest_timestamp or 0,
                    e.size,
                )
            )
        except struct.error as error:
            raise ValueError(f"manifest entry can't be encoded: {error}") from None
    return b"".join(parts)


# --- reading ----------------------------------------------------------------


class _Reader:
    def __init__(self, data: bytes, pos: int) -> None:
        self.data, self.pos = data, pos

    def unpack(self, layout: struct.Struct) -> tuple[Any, ...]:
        if self.pos + layout.size > len(self.data):
            raise WALCorrupted("truncated snapshot")
        values = layout.unpack_from(self.data, self.pos)
        self.pos += layout.size
        return values

    def string(self) -> str:
        value, self.pos = decode_str(self.data, self.pos)
        return value

    def labels(self) -> Labels:
        value, self.pos = decode_labels(self.data, self.pos)
        return value

    def raw(self, length: int) -> bytes:
        if self.pos + length > len(self.data):
            raise WALCorrupted("truncated snapshot")
        value = self.data[self.pos : self.pos + length]
        self.pos += length
        return value

    def items[T](self, read: Callable[[], T]) -> list[T]:
        # Not preallocated from the count: a corrupt count of 4 billion fails
        # at the first item that isn't there, having allocated nothing.
        (count,) = self.unpack(_COUNT)
        return [read() for _ in range(count)]


def decode_manifest(data: bytes) -> tuple[ManifestEntry, ...]:
    """The entries `encode_manifest` wrote; WALCorrupted for anything else.

    It has no snapshot LSN, so the last entry's END is checked by `decode`.

    A codec half fuzzed on its own: `decode` reads the manifest inside a
    snapshot, so nothing in gregoreo calls this; the codec's tests and the
    decoder fuzz do, against `encode_manifest`. The dead-code gate keeps it
    by name (vulture_whitelist.py).
    """
    reader = _Reader(data, 0)
    entries = _decode_manifest(reader)
    if reader.pos != len(data):
        raise WALCorrupted("trailing bytes in manifest")
    return entries


def _decode_manifest(r: _Reader) -> tuple[ManifestEntry, ...]:
    def _decode_manifest_entry() -> ManifestEntry:
        start, end, chain, form, physical, has_newest, newest, size = r.unpack(_MANIFEST_ENTRY)
        # One encoding per entry, so decoding stays exact: a known form, a flag
        # of 0 or 1, zeros where nothing is held, and a `.seg`'s size its range.
        if form not in (_SEG_FORM, _COL_FORM):
            raise WALCorrupted(f"unknown segment form {form} in a manifest")
        if has_newest > 1:
            raise WALCorrupted(f"bad newest flag {has_newest} in a manifest")
        if not has_newest and newest != 0:
            raise WALCorrupted("a newest time where there is none in a manifest")
        if form == _SEG_FORM and physical != _NO_HASH:
            raise WALCorrupted("a physical hash on a .seg in a manifest")
        if form == _SEG_FORM and size != end - start:
            raise WALCorrupted(
                f"a .seg of size {size} in a manifest, not end - start {end - start}"
            )
        try:
            return ManifestEntry(
                start,
                end,
                chain,
                form == _COL_FORM,
                physical if form == _COL_FORM else None,
                newest if has_newest else None,
                size,
            )
        except ValueError as error:
            # An empty or reversed range, or a `.col` of size 0: the entry's own
            # checks, as corruption here, not a crash (no ValueError escapes).
            raise WALCorrupted(f"a manifest entry not as we write them: {error}") from None

    entries = tuple(r.items(_decode_manifest_entry))
    for older, newer in itertools.pairwise(entries):
        if older.end != newer.start:
            raise WALCorrupted(f"manifest entries not contiguous: {older.end} then {newer.start}")
    return entries
