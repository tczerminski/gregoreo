"""A segment's file and its records, read in the order a segment must have them.

The names its two forms go by (`.seg`, and `.col` once compacted), the frame
around its events, and `SegmentReader`, which reads one segment's records. No
file is opened here: which segments there are, and when each is read, is the
log's business (tenant_log.py).
"""

import contextlib
import hashlib
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass

from gregoreo.facts.infrastructure.event_log import (
    RecordType,
    SegmentHeader,
    decode_segment_header,
    hash_record,
)
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, WALCorrupted

# What a segment's file name is made of (segment_name), and read back by.
SEGMENT_PREFIX, SEGMENT_SUFFIX = "wal/", ".seg"
# A compacted segment: the same segment in its other form, beside the `.seg`
# only while it is written and committed (docs/adr/0040: a `.col` replaces
# its `.seg`, it is not a second source of truth).
COL_SUFFIX = ".col"
# SEGMENT_HEADER payload (codec in event_log): LOG_ID|START_LSN|PREV_HASH.
# PREV_HASH is the SHA-256 of the previous segment's records (32 zero bytes
# for the log's first segment), each hashed as LSN u64|TYPE u8|LENGTH
# u32|payload, in order (event_log.hash_record). Over the records, not the
# file's bytes: the chain then means the same on any medium (a memory one
# has no bytes), and a record's own CRC already covers its bytes on disk.
NO_HASH = bytes(32)
# Records that frame a segment; anywhere else, they are corruption.
FRAMING = frozenset({RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END})


def segment_name(start: int) -> str:
    # Zero-padded, so names sort like the LSNs they hold; 20 digits fit any u64.
    return f"{SEGMENT_PREFIX}{start:020d}{SEGMENT_SUFFIX}"


def compacted_name(start: int) -> str:
    """A segment's compacted form: named by the segment's start, padded alike.

    Its offsets are its own, from 0 (`base_of` gives it 0), as a catalog
    generation's are: the segment's LSNs are stored inside it (compacted.py).
    """
    return f"{SEGMENT_PREFIX}{start:020d}{COL_SUFFIX}"


def base_of(name: str) -> int:
    """A file's first LSN, from its name: a segment's start, 0 for every other file.

    What a disk medium opens a file with (DiskMedium's `base_of`): the base
    lives in the name, never in the file, so a file's size is its records'
    bytes on disk as in the model. Only a name `segment_name` writes counts;
    anything else that merely looks like one ("wal/5.seg") is not a segment.
    """
    digits = name.removeprefix(SEGMENT_PREFIX).removesuffix(SEGMENT_SUFFIX)
    if digits.isascii() and digits.isdigit() and segment_name(int(digits)) == name:
        return int(digits)
    return 0


@dataclass(frozen=True)
class SegmentInfo:
    """One segment: LSNs [start, end). The active segment's end moves.

    `newest_timestamp`: the newest sample time among its events, None if it
    has none; what retention compares with the TTL (docs/adr/0029).
    `compacted`: held as a `.col` (`name` is then `compacted_name(start)`).
    """

    start: int
    end: int
    name: str
    newest_timestamp: int | None = None
    compacted: bool = False


class SegmentReader:
    """One segment's records in the order a segment must have them, hashed as read.

    `read_head` reads SEGMENT_HEADER, the SNAPSHOT records and SNAPSHOT_END,
    and gives them as a `Head` if they were all there; `rest` then yields the records
    after them, refusing any framing record among them. Every record read
    goes into `hash`, so the chain is checked in the same pass that replays
    the segment, never a pass of its own.
    """

    @dataclass(frozen=True)
    class Head:
        """A segment's header and its whole snapshot's payloads.

        Returned by `read_head`, so a caller holds both as known, where the
        reader's own attributes stay None until they are read: options were
        `read_head` saying only whether they were there (each caller then
        rechecking attributes the type checker can't tie to that answer)
        or this."""

        header: SegmentHeader
        snapshot: list[bytes]

    def __init__(self, records: Iterable[tuple[int, int, bytes]]) -> None:
        self._records = iter(records)
        self.hash = hashlib.sha256()
        self.header: SegmentHeader | None = None
        self.snapshot: list[bytes] | None = None  # payloads, once SNAPSHOT_END was read
        self.events_start = 0  # LSN right after SNAPSHOT_END
        self.end = 0  # LSN right after the last record read

    def _next(self) -> tuple[int, int, bytes] | None:
        record = next(self._records, None)
        if record is not None:
            hash_record(self.hash, *record)
            self.end = record[0] + HEADER_SIZE + len(record[2])
        return record

    def read_head(self) -> SegmentReader.Head | None:
        """The header and a whole snapshot, if they are there; None if the records
        end first (an empty segment too); WALCorrupted for anything out of order."""
        if (record := self._next()) is None:
            return None
        self.header = header = decode_segment_header(record[1], record[2])
        payloads: list[bytes] = []
        while (record := self._next()) is not None:
            lsn, rtype, payload = record
            if rtype == RecordType.SNAPSHOT:
                payloads.append(payload)
                continue
            if rtype != RecordType.SNAPSHOT_END:
                raise WALCorrupted(f"record of type {rtype} inside a snapshot")
            if payload:
                raise WALCorrupted("snapshot end with a payload")
            # The codec refuses no payloads too; checked here as well so a
            # snapshot that is never decoded (an older segment's) is still
            # held to the same frame.
            if not payloads:
                raise WALCorrupted("snapshot end without a snapshot")
            self.snapshot = payloads
            self.events_start = lsn + HEADER_SIZE
            return SegmentReader.Head(header, payloads)
        return None

    def rest(self) -> Iterator[tuple[int, int, bytes]]:
        """The records after the snapshot: events, deliveries, applied configs."""
        if self.snapshot is None:
            raise RuntimeError("read_head first")
        while (record := self._next()) is not None:
            if record[1] in FRAMING:
                raise WALCorrupted(f"framing record of type {record[1]} among events")
            yield record


@contextlib.contextmanager
def in_segment(start: int) -> Iterator[None]:
    """WALCorrupted raised inside names segment `start`, unless it does already.

    `gregoreo verify` (and a start) must say which segment failed and which
    check: the check's message says what failed, and a frame's (the WAL's
    "corrupted at LSN"), the lineage's or the leaders' can't know the file
    they were read from. Options were each check taking the segment to name
    (a parameter through the WAL's reader, the lineage, the leaders, for one
    word in a message) or naming it where the segment is read (this).
    """
    try:
        yield
    except WALCorrupted as error:
        if re.search(rf"\bsegment {start}\b", str(error)):
            raise
        raise WALCorrupted(f"segment {start}: {error}") from error
