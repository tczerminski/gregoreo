"""The log's wire primitives: its one string format, its one labels format,
and the codes of the entries inside an EVENTS record.

A leaf module: it imports nothing of the log's codecs, so every codec can
import it. They lived in event_log.py, and decision_codec.py needed them
while event_log.py needed decision_codec.py to dispatch on the decision
entries: a mutual import, which worked only by binding a module and reading
its names late. Options were that late binding (an import order every
reader had to understand), copies in decision_codec.py (two string formats
that could drift apart), or this module. Decided: this module. Every
codec imports these names from here, where they are defined.

    str:    LENGTH u16 | UTF-8 bytes
    labels: COUNT u32, then NAME str | VALUE str per pair
"""

import struct
from enum import IntEnum

from gregoreo.facts.domain.labels import Labels
from gregoreo.facts.domain.series import TooLargeForTheLog
from gregoreo.facts.infrastructure.wal import WALCorrupted

_U16 = struct.Struct("<H")
_U32 = struct.Struct("<I")


class EntryType(IntEnum):
    """What one entry inside an EVENTS record is."""

    SAMPLE = 0
    DEFINITION = 1
    # A new leader for a scraping cluster (docs/adr/0034): an entry, not a record
    # type, so it shares the record, the CRC and the sync of the sample it
    # lets in.
    SCRAPING_LEADER_CHANGED = 2
    # A check's decisions, right after the sample that caused them, in the
    # canonical order (decision_codec.py, docs/adr/0049).
    SERIES_PHASE_CHANGED = 3
    ALERT_CHANGED = 4


def encode_str(s: str) -> bytes:
    raw = s.encode("utf-8")
    if len(raw) > 0xFFFF:
        raise TooLargeForTheLog(f"string too long for the log: {s[:40]!r}...")
    return _U16.pack(len(raw)) + raw


def decode_str(payload: bytes, pos: int) -> tuple[str, int]:
    if pos + _U16.size > len(payload):
        raise WALCorrupted("truncated string")
    (length,) = _U16.unpack_from(payload, pos)
    pos += _U16.size
    if pos + length > len(payload):
        raise WALCorrupted("truncated string")
    try:
        return payload[pos : pos + length].decode("utf-8"), pos + length
    except UnicodeDecodeError:
        raise WALCorrupted("bad string") from None


def encode_labels(labels: Labels) -> bytes:
    """COUNT (u32), then NAME and VALUE per pair as u16-length strings.

    Roomier than a definition's u8 lengths (event_log.encode_definition):
    deliveries and snapshots copy labels of whatever the log accepted, and
    it costs nothing there. Shared with the snapshot codec, so labels are
    one format.
    """
    return b"".join(
        (_U32.pack(len(labels.pairs)), *(encode_str(x) for pair in labels.pairs for x in pair))
    )


def decode_labels(payload: bytes, pos: int) -> tuple[Labels, int]:
    """Labels `encode_labels` wrote at `pos`, and where they end; WALCorrupted otherwise."""
    if pos + _U32.size > len(payload):
        raise WALCorrupted("truncated labels")
    (count,) = _U32.unpack_from(payload, pos)
    pos += _U32.size
    pairs = []
    # Not preallocated from the count: a corrupt count of 4 billion fails at
    # the first string that isn't there, having allocated nothing.
    for _ in range(count):
        name, pos = decode_str(payload, pos)
        value, pos = decode_str(payload, pos)
        pairs.append((name, value))
    try:
        return Labels(tuple(pairs)), pos
    except ValueError:
        raise WALCorrupted("labels not sorted or not unique") from None
