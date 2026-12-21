"""A tenant's log: WAL segments and the series catalog over a medium (docs/adr/0025),
each segment beginning with a header and a snapshot (docs/adr/0027), a closed
one kept as a `.seg` or compacted to a `.col` (segment compaction)."""

import contextlib
import hashlib
import itertools
import os
import re
import struct
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Sequence
from dataclasses import dataclass, replace

from gregoreo.facts.domain import (
    CheckQuarantined,
    CompactionFailed,
    ConfigApplied,
    Delivered,
    DeliveryFailing,
    DeliveryRestored,
    DomainEvent,
    HAConfigApplied,
    HALeaderChanged,
    Labels,
    Recorded,
    RetentionForced,
    SampleAppended,
    SegmentCompacted,
    SeriesDefined,
    SeriesDropped,
    SeriesId,
)
from gregoreo.facts.domain.audit import Audited, AuditEntry
from gregoreo.facts.domain.events import holds
from gregoreo.facts.domain.ha import HALeaders
from gregoreo.facts.domain.open_alerts import OpenAlertsState
from gregoreo.facts.domain.snapshot import ManifestEntry, Snapshot
from gregoreo.facts.infrastructure import compacted, snapshot_codec
from gregoreo.facts.infrastructure.audit_log import AUDIT, AuditLog
from gregoreo.facts.infrastructure.event_log import (
    LOG_ID_SIZE,
    Encoded,
    RecordType,
    SegmentHeader,
    decode_definition,
    decode_record,
    decode_segment_header,
    encode_definition,
    encode_events,
    encode_segment_header,
    event_lsns,
    hash_record,
    pack_events,
    pack_fact,
)
from gregoreo.facts.infrastructure.medium import Medium, RecordFile
from gregoreo.facts.infrastructure.wal import HEADER_SIZE, MAX_PAYLOAD_SIZE, WALCorrupted
from gregoreo.facts.infrastructure.wire import EntryType

_SEGMENT_PREFIX, _SEGMENT_SUFFIX = "wal/", ".seg"
# A compacted segment: the same segment in its other form, beside the `.seg`
# only while it is written and committed (docs/adr/0040: a `.col` replaces
# its `.seg`, it is not a second source of truth).
_COL_SUFFIX = ".col"
_CATALOG_PREFIX, _CATALOG_SUFFIX = "series.", ".catalog"
# A catalog entry: WAL_LSN, then the definition as the WAL stores it
# (SERIES_ID|LABELS_COUNT|labels, see event_log.py). The LSN says where the
# definition is in the log: recovery uses it to tell definitions whose
# segment is gone (only the catalog has them) from those it will meet in a
# segment, and to check that the two agree.
_LSN = struct.Struct("<Q")
# A CATALOG_DROPS payload (docs/adr/0030): DROP_LSN|COUNT, then COUNT x
# SERIES_ID u64, ascending; DROP_LSN is that of the SERIES_DROPPED record.
# Only which series and where, not the reason, note or time: what keeps a
# series dropped once its record's segment is gone is the first, and the
# reason, note and time are in the audit log (docs/adr/0031). One entry per record,
# never split: its 12 bytes of head are fewer than the record's 15 (reason,
# time, note length, count), so whatever fits the record fits the entry.
_DROPS = struct.Struct("<QI")
_SERIES_ID = struct.Struct("<Q")

# Which log a file belongs to (LOG_ID_SIZE, event_log): random, made with
# the log's first segment, in every segment header and the catalog header
# (docs/adr/0027). Random rather than the tenant's name: a tenant re-created
# under the same name, or a copy restored next to the original, shares the
# name but not the history, and mixing their files must be refused.
#
# SEGMENT_HEADER payload (codec in event_log): LOG_ID|START_LSN|PREV_HASH.
# PREV_HASH is the SHA-256 of the previous segment's records (32 zero bytes
# for the log's first segment), each hashed as LSN u64|TYPE u8|LENGTH
# u32|payload, in order (event_log.hash_record). Over the records, not the
# file's bytes: the chain then means the same on any medium (a memory one
# has no bytes), and a record's own CRC already covers its bytes on disk.
_NO_HASH = bytes(32)
# CATALOG_HEADER payload: LOG_ID|NEXT_SERIES_ID u64. CATALOG_END payload:
# COUNT u32|SHA-256 of the records between the header and the end, each
# hashed as a segment's are (LSN|TYPE|LENGTH|payload, see hash_record).
_CATALOG_HEADER = struct.Struct("<16sQ")
_CATALOG_END = struct.Struct("<I32s")
# Records that frame a segment; anywhere else, they are corruption.
FRAMING = frozenset({RecordType.SEGMENT_HEADER, RecordType.SNAPSHOT, RecordType.SNAPSHOT_END})


def _random_log_id() -> bytes:
    return os.urandom(LOG_ID_SIZE)


class LogNotCreated(Exception):
    """A read-only log met a log that is not there yet: no segment, or one caught
    mid-creation, which a start deletes and writes again (TenantLog's
    `read_only`). Nothing in it was ever acknowledged.

    Not WALCorrupted: no damage, and beside `ingest` it is either `ingest`
    creating the log right now or what its next start repairs. What
    `gregoreo verify` says for it is `--data`'s, as for a directory with no
    log at all (exit 2)."""


def segment_name(start: int) -> str:
    # Zero-padded, so names sort like the LSNs they hold; 20 digits fit any u64.
    return f"{_SEGMENT_PREFIX}{start:020d}{_SEGMENT_SUFFIX}"


def compacted_name(start: int) -> str:
    """A segment's compacted form: named by the segment's start, padded alike.

    Its offsets are its own, from 0 (`base_of` gives it 0), as a catalog
    generation's are: the segment's LSNs are stored inside it (compacted.py).
    """
    return f"{_SEGMENT_PREFIX}{start:020d}{_COL_SUFFIX}"


def base_of(name: str) -> int:
    """A file's first LSN, from its name: a segment's start, 0 for every other file.

    What a disk medium opens a file with (DiskMedium's `base_of`): the base
    lives in the name, never in the file, so a file's size is its records'
    bytes on disk as in the model. Only a name `segment_name` writes counts;
    anything else that merely looks like one ("wal/5.seg") is not a segment.
    """
    digits = name.removeprefix(_SEGMENT_PREFIX).removesuffix(_SEGMENT_SUFFIX)
    if digits.isascii() and digits.isdigit() and segment_name(int(digits)) == name:
        return int(digits)
    return 0


def catalog_name(lsn: int) -> str:
    """A catalog generation's file: `lsn` is the log's end when it was started."""
    # Padded like a segment's, so generations sort by age (docs/adr/0030).
    return f"{_CATALOG_PREFIX}{lsn:020d}{_CATALOG_SUFFIX}"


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


@dataclass(frozen=True)
class ColFound:
    """A segment's `.col` as recovery found it, for `_resolve_compacted`.

    `physical_hash`: the hash it was verified to (its COL_END's, recomputed
    over its records, which expand to its segment); None if it is unfinished,
    or was not read whole: one no fact names is read for its header only, as
    it is deleted either way.
    """

    physical_hash: bytes | None


@dataclass(frozen=True)
class CatalogDrop:
    """A CATALOG_DROPS entry: the series a SERIES_DROPPED record named (docs/adr/0030).

    Not a domain event, and never turned into one: see `_below`.
    """

    series_ids: tuple[SeriesId, ...]


@dataclass(frozen=True)
class CatalogHeader:
    """A catalog generation's first record (docs/adr/0030).

    `next_series_id`: no series defined after the generation was started
    gets a lower ID. Here, not only in the entries: once the highest ID is
    compacted away, nothing else on the medium says it was handed out.
    """

    log_id: bytes
    next_series_id: int


def encode_catalog_header(header: CatalogHeader) -> bytes:
    if len(header.log_id) != LOG_ID_SIZE:
        raise ValueError("log id of the wrong size")
    return _CATALOG_HEADER.pack(header.log_id, header.next_series_id)


def decode_catalog_header(rtype: int, payload: bytes) -> CatalogHeader:
    """What a generation's first record holds; WALCorrupted for anything else."""
    if rtype != RecordType.CATALOG_HEADER:
        raise WALCorrupted("catalog does not begin with a header")
    if len(payload) != _CATALOG_HEADER.size:
        raise WALCorrupted("bad catalog header")
    return CatalogHeader(*_CATALOG_HEADER.unpack(payload))


def encode_catalog_end(count: int, digest: bytes) -> bytes:
    if len(digest) != len(_NO_HASH):
        raise ValueError("hash of the wrong size")
    return _CATALOG_END.pack(count, digest)


def decode_catalog_end(rtype: int, payload: bytes) -> tuple[int, bytes]:
    """(COUNT, SHA-256) of a generation's base, from its CATALOG_END."""
    if rtype != RecordType.CATALOG_END:
        raise WALCorrupted(f"record of type {rtype} is not a catalog end")
    if len(payload) != _CATALOG_END.size:
        raise WALCorrupted("bad catalog end")
    count, digest = _CATALOG_END.unpack(payload)
    return count, digest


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


def empty_snapshot(lsn: int) -> Snapshot:
    """The state of a log with nothing in it yet: what its first segment begins with."""
    return Snapshot(lsn, {}, (), -1, OpenAlertsState((), ()), {}, None)


class TenantLog:
    """The store's EventLog over a medium: WAL segments plus the series catalog.

    Segments: the WAL cut into files named by their first LSN. LSNs stay the
    global byte offset across all of them, so nothing that holds an LSN
    changes meaning. The store calls `roll` between batches; a segment whose
    events reached `segment_size` is closed and a new one started, beginning
    with a header and a snapshot of the store's state (docs/adr/0027).
    Closed segments can be deleted, oldest first.

    Catalog: every series definition, with the LSN of its WAL record, and
    every drop of series (docs/adr/0030), with the LSN of its SERIES_DROPPED
    record. The WAL record is written first, then the catalog record, both
    synced. The catalog may lag the WAL (a crash between the two), never
    lead it; recovery appends what it lacks. Once the catalog holds a
    segment's definitions and drops, the segment can go: its series stay
    defined, and its dropped series stay dropped. Once a drop's segment is
    gone too, its series leave the catalog: `compact_catalog` writes the
    next generation without them (docs/adr/0030).
    """

    class Compaction:
        """The `.col` being written (begin, write, seal), one at a time.

        `hash`: the physical hash of the records appended so far, kept as they
        are written, as the active segment's chain hash is; `end`: the COL_END
        payload once appended; `sealed`: the physical hash, once seal checked it;
        `size`: the bytes appended so far, as the medium counts them (each
        record's header and payload), what its SegmentCompacted says; `first`:
        the first record appended, (offset, type, payload), its COL_HEADER if
        the builder's records are right.
        """

        def __init__(self, start: int, file: RecordFile) -> None:
            self.start, self.file = start, file
            self.hash = hashlib.sha256()
            self.end: bytes | None = None
            self.sealed: bytes | None = None
            self.size = 0
            self.first: tuple[int, int, bytes] | None = None

    class Leaders:
        """Each HA cluster's leader at each point of the log, to refuse a log whose
        leader changes contradict it (docs/adr/0034). Seeded from the oldest
        retained snapshot and fed every event recovery yields after it, the
        same `apply` and `observe` the store makes, so it holds what the store
        will. A log we wrote never fails these:
          - a change whose `previous` is not the cluster's leader at that point
            (None while it has one, or a replica that isn't it);
          - a change to the leader the cluster has already;
          - a later snapshot whose HA config or leaders are not the replay's.

        Why here, as _Lineage is for series, and not in HALeaders.apply: this
        knows the events came from a medium and reports WALCorrupted before the
        store acted on any of them, and the domain keeps `apply` a plain
        function of what it is told. The cost: the leaders are replayed twice
        per start, here and in the store, a dict lookup per sample.
        """

        def __init__(self, first: Snapshot, lineage: _Lineage) -> None:
            self._leaders = HALeaders(first.ha_config)
            self._leaders.restore(first.ha_leaders, first.ha_config)
            self._lineage = lineage

        def check(self, entry: Recorded[DomainEvent]) -> None:
            match entry.event:
                case HALeaderChanged(cluster, previous, leader) as change:
                    held = self._leaders.table().get(cluster)
                    current = held[0] if held is not None else None
                    if leader == current:
                        raise WALCorrupted(
                            f"leader change of {cluster!r} at LSN {entry.lsn} to {leader!r}, "
                            "which leads it already"
                        )
                    if previous != current:
                        raise WALCorrupted(
                            f"leader change of {cluster!r} at LSN {entry.lsn} replaces "
                            f"{previous!r}, but the leader is {current!r}"
                        )
                    self._leaders.apply(change)
                case HAConfigApplied() as applied:
                    self._leaders.apply(applied)
                case SampleAppended(series_id, sample):
                    # Checked by _Lineage first: the series is alive.
                    self._leaders.observe(self._lineage.labels(series_id), sample.timestamp)
                case _:
                    pass  # no other fact moves a leader

        def agree(self, start: int, snapshot: Snapshot) -> None:
            """WALCorrupted if segment `start`'s snapshot disagrees with the replay to it."""
            if snapshot.ha_config != self._leaders.config:
                raise WALCorrupted(
                    f"the HA config in segment {start}'s snapshot disagrees with the log "
                    "replayed up to it"
                )
            if snapshot.ha_leaders != self._leaders.table():
                raise WALCorrupted(
                    f"the HA leaders in segment {start}'s snapshot disagree with the log "
                    "replayed up to it"
                )

    def __init__(
        self,
        medium: Medium,
        segment_size: int = 64 << 20,
        new_log_id: Callable[[], bytes] = _random_log_id,
        *,
        full_read: bool = False,
        read_only: bool = False,
    ) -> None:
        # Positive, so a segment that reached the limit holds a record and the
        # next one starts elsewhere: with 0 an empty segment would "roll" to
        # a file of the same name.
        if segment_size <= 0:
            raise ValueError("segment_size must be positive")
        self._medium = medium
        self._segment_size = segment_size
        self._files: dict[int, RecordFile] = {}  # start -> segment, oldest first
        # start -> the newest sample time in it (None: no sample), kept as
        # samples are written and read back on recovery, which reads every
        # event anyway. Options were a field in the segment header (known
        # only once the segment is closed, and a header can't be rewritten
        # without breaking the hash chain) or rereading a segment when
        # retention asks (a decode of 64 MiB per segment per roll); this is
        # an int per segment.
        self._newest: dict[int, int | None] = {}
        self._catalog: RecordFile | None = None
        # WAL LSNs of the definitions and drops the catalog holds (one set:
        # an LSN is one record's or one entry's, never both). One int per
        # series ever defined, the same order of memory as the registry
        # itself; enough to reconcile and to check a deletion without
        # rereading the catalog file.
        self._cataloged: set[int] = set()
        # The catalog's drop entries: DROP_LSN -> the series named. What
        # compaction looks at, at every retention pass, to know without
        # reading the catalog whether any definition can leave; one entry
        # per drop record until its definitions leave with it.
        self._drops: dict[int, tuple[SeriesId, ...]] = {}
        # The current generation: (its LSN, the next series ID its header
        # gives). Other generations found by recovery, to delete once it
        # has passed (see _open_catalog).
        self._generation = (0, 0)
        self._stale: list[str] = []
        self._new_log_id = new_log_id
        self._log_id = b""
        # SHA-256 of the active segment's records so far, kept as they are
        # written: the next segment's header needs it at the roll. Options
        # were rereading the segment at the roll (64 MiB of reads per roll,
        # but a hash that is plainly of what the medium holds) or this, a
        # hash update per append over bytes just written anyway. Every write
        # to a segment goes through _write or _start_segment, which keep it.
        self._hash = hashlib.sha256()
        # Where the active segment's events begin (after its snapshot).
        self._events_start = 0
        # A newest segment without a whole snapshot, to delete once recovery
        # has checked everything else (see recover).
        self._dropped: int | None = None
        # The first replayed segment's snapshot, read by recover (the oldest
        # retained with `full_read`, H in a local start): what the store
        # seeds HA leaders from, and recovery checks them from
        # (docs/adr/0034).
        self._first: Snapshot | None = None
        # Set by finish_recovery, after recover's events have all been read:
        # only then are the active segment's hash and events start known and
        # its torn tail cut, so writing or rolling before is a caller's bug,
        # refused rather than chaining a wrong hash.
        self._recovered = False
        # What finish_recovery repairs, once recover's events are all read:
        # (definitions and drops the catalog lacks, the next series ID).
        self._unrepaired: tuple[list[tuple[int, SeriesDefined | SeriesDropped]], int] | None = None
        # One above every series ID recovery met, dropped or not: the
        # catalog's definitions of series whose drop aged out are met but
        # not replayed, so the registry can't count them itself.
        self._next_series_id = 0
        # docs/adr/0031. The audit log, on the same medium, opened by
        # recover. Why here, behind the EventLog port, and not a port of its
        # own: it lives and dies with this log (same medium, same log id,
        # same recovery that must refuse before repairing anything), and
        # the one guard it needs, never deleting a segment the audit hasn't
        # reached, is this log's delete. Options were an audit port next to
        # the log, wired by the composition root (two objects every test and
        # root must pair, and the delete would need the other's position) or
        # this; a log that never deletes (the bench's) can keep none.
        self._audit: AuditLog | None = None
        # The WAL position the audit has accounted for: every auditable fact
        # and decision below it is in the audit. Moved by `audit`, which the
        # store calls after every write it makes (with nothing, if nothing
        # was auditable); at recovery the active segment's start, since a
        # roll comes only after the audit of everything before it.
        #
        # Why a position and not the audit's last SOURCE_LSN: a segment of
        # samples that decided nothing has no entry at all, so the last
        # SOURCE_LSN would stay below its end forever and the guard would
        # refuse to delete it. Only the writer knows it has audited a write
        # that had nothing to audit.
        self._audited = 0
        # Segment compaction (docs/adr/0040). `_files` holds each retained
        # segment's file in whichever form holds it; `_cols`, the starts held
        # as a `.col`. Options were a second dict of `.col` files (every reader
        # would look in two places, and the order of segments would live in two
        # dicts) or one file per segment plus this set: what reads a segment
        # asks its form once (_logical).
        self._cols: set[int] = set()
        # Retained segments a durable SegmentCompacted names: compacted for
        # good, so never compactable again, whichever form holds them (a
        # reference log that keeps the `.seg`, tests/stores.py's KeepingLog,
        # keeps the fact too). Filled by recovery and by `append`.
        self._facts: dict[int, SegmentCompacted] = {}
        self._compaction: TenantLog.Compaction | None = None
        # Recovery only: what was found of the `.col` files (the verified
        # `.col` of each segment read through one), and the starts with both
        # forms; settled by _settle_forms once the whole log was read.
        self._found: dict[int, ColFound] = {}
        self._beside: set[int] = set()
        # The closed segments retained, oldest first, each as the next roll's
        # snapshot will name it (docs/adr/0042, "The manifest: a snapshot
        # section" and "Every deletion is a fact before its file goes"): the
        # newest snapshot's manifest, advanced by every fact since. A roll
        # adds the segment it closes; a SegmentCompacted turns an entry into
        # its `.col`; a RetentionForced removes the
        # oldest entry, before its file goes (delete_segment refuses a
        # segment still listed). A dict by start, insertion-ordered, so the
        # oldest is the first key and an entry is found by its start.
        # Options were deriving it from `_files` when asked (the files say
        # what is there, not what should be, which is what a start checks
        # them against) or keeping it here, the log's own record of what
        # its facts say.
        self._manifest: dict[int, ManifestEntry] = {}
        # docs/adr/0042, "The local start, step by step". How a start reads the log:
        # by default from local state, the hot tail alone (the newest closed
        # segment, H, and the active one, A), every older segment checked
        # against A's manifest by name, form and size without being read;
        # with `full_read`, every retained segment, as every start did
        # before (the tests' oracle, and `verify`'s read).
        #
        # Options were one mode (local only: no oracle to hold it to, and
        # the full check option (b) defers would be a second copy of this
        # code; full only: start time and memory grow with the TTL, and
        # cold segments would be fetched at every start), a subclass for
        # the full read (two recoveries to keep in step, where they differ
        # only in where the replay starts) or a flag (this): one `_replay`,
        # over the segments `_replayed` names.
        #
        # An oracle for the log and the store's answers, not for how a plain
        # projection warms up: a full-read restart replays the whole log into
        # one, while `subscribe` warms one from the hot tail in either mode
        # (TimeSeriesStore.subscribe). Nothing in production subscribes on a
        # full read; a test holding plain projections to it must not.
        self._full_read = full_read
        # `gregoreo verify`'s log: where recovery would create or delete a
        # file before it has a log to read (the log's creation, begun or
        # not), it raises LogNotCreated instead. Every other repair waits for
        # finish_recovery, which a read-only reader never calls, so with this
        # no recovery path writes. Options were the medium alone refusing
        # (a read-only DiskMedium does, with PermissionError: a disk failure's
        # exit 70 for a state that holds no data, and a writable medium,
        # such as the model, would be written) or this, a rule of the log's,
        # on any medium.
        self._read_only = read_only
        # The starts the replay reads, oldest first, once recover was
        # called: every retained segment with `full_read`, else [H, A]
        # ([A] with no closed segment). What `replay_starts` gives the store.
        self._replayed: list[int] = []
        # Retained segments opened but never read: those a local start skips.
        # Their file is recovered (strictly, as a closed segment) the first
        # time anything reads it (_file): `replay` below the hot tail,
        # read_series. Not retention's delete, which deletes it unread. Options
        # were reading them at the start anyway (what a local start exists not
        # to do), seeding each file's end from the manifest (a second way to
        # know where a file ends, trusted where the medium's own read checks
        # every record) or this, "verified when read" (docs/adr/0042): damage
        # to its frames, CRCs or header is found by the first reader, as
        # WALCorrupted, rather than at the start; to its contents past that (a
        # `.col`'s physical hash, the chain), by `verify` alone.
        self._unread: set[int] = set()
        # Recovery only, local: the active snapshot's manifest entries of the
        # segments it doesn't read, what _settle_forms trusts their form by.
        self._listed: dict[int, ManifestEntry] = {}
        # Where the replay's valid records end, once it was read whole: what
        # `verify` reports. Not the active file's `end`, which a torn tail
        # left for finish_recovery leaves unknown until the cut.
        self._replayed_to: int | None = None
        # A read-only full read only (`verify`, beside `ingest`): the segments
        # it read whole whose file the manifest it ends with lists, yet the
        # medium no longer holds; by start, the name it expected and whether
        # what it read was a `.col`. See `gone`.
        self._gone: dict[int, tuple[str, bool]] = {}

    @staticmethod
    def encode(events: Sequence[DomainEvent]) -> Encoded:
        """Encode one sample's events; ValueError if the WAL or the catalog can't hold them."""
        encoded = encode_events(events)
        # Checked here, before anything is written: a definition the catalog
        # can't hold, found only after its WAL record is durable, would leave
        # a series recovery can never catalog. A catalog entry is 7 bytes
        # longer than the WAL's (an LSN for the entry type), so a definition
        # that fits a WAL record may not fit a catalog record. Through the
        # store it always does (a definition comes with its sample's 26
        # bytes), but the log doesn't rely on its caller for that.
        for event in events:
            if isinstance(event, SeriesDefined):
                size = _LSN.size + len(encode_definition(event.series_id, event.labels))
                if size > MAX_PAYLOAD_SIZE:
                    raise ValueError("series definition too large for the catalog")
        return encoded

    @property
    def _active(self) -> RecordFile:
        return self._files[next(reversed(self._files))]

    def _opened(self) -> tuple[RecordFile, AuditLog]:
        """The catalog and the audit, which `recover` opens; RuntimeError before it.

        Options were an assert at each use (a check `python -O` drops, and an
        AssertionError for a caller's out-of-order call) or this: one refusal,
        and the type checker then knows both are there."""
        if self._catalog is None or self._audit is None:
            raise RuntimeError("recover first")
        return self._catalog, self._audit

    def _ready(self) -> tuple[RecordFile, AuditLog]:
        if not self._recovered:
            raise RuntimeError("read every recovered event before writing to the log")
        return self._opened()

    def _write(self, rtype: int, payload: bytes) -> int:
        self._ready()
        lsn = self._active.append(rtype, payload)
        hash_record(self._hash, lsn, rtype, payload)
        return lsn

    def append_encoded(self, batch: Sequence[Encoded]) -> Iterator[tuple[int, list[int]]]:
        """Write a batch to the active segment; yields (index in batch, LSN of each
        event) once its record and the record's catalog entries are durable."""

        for indexes, payload in pack_events(batch):
            lsn = self._write(RecordType.EVENTS, payload)
            # WAL first, then the catalog, then the caller hears of it.
            # Options for the order: catalog first would let the catalog
            # hold a series the WAL never got (a crash in between), and
            # recovery couldn't tell it from corruption; WAL first leaves
            # the catalog behind at worst, and recovery repairs that from
            # the WAL. Yielding only after both means a caller never acts on
            # a definition recovery would still have to repair, though a
            # crash in between still raises to a caller whose batch is
            # durable: at least once, as everywhere else.
            self._saw(next(reversed(self._files)), (batch[i].newest for i in indexes))
            # (LSN, encoded definition) of each definition in the record,
            # sliced from the bytes just written rather than encoded again:
            # what the catalog gets is then exactly what the WAL holds.
            # Inline, not a closure: this runs once per record written.
            entries = []
            for index, lsns in event_lsns(batch, indexes, lsn):
                data, offsets = batch[index].data, batch[index].offsets
                ends = [*offsets[1:], len(data)]
                for start, end, event_lsn in zip(offsets, ends, lsns, strict=True):
                    if data[start] == EntryType.DEFINITION:
                        entries.append((event_lsn, data[start + 1 : end]))
            if entries:
                # The record's definitions to the current generation, each
                # catalog record synced before the next, as with every
                # multi-record write.
                catalog, _ = self._ready()
                for definitions in _definition_payloads(entries):
                    catalog.append(RecordType.DEFINITIONS, definitions)
                self._cataloged.update(event_lsn for event_lsn, _ in entries)
            yield from event_lsns(batch, indexes, lsn)

    def _saw(self, start: int, timestamps: Iterable[int | None]) -> None:
        """Note sample times durable in segment `start`."""
        known = [t for t in (self._newest[start], *timestamps) if t is not None]
        self._newest[start] = max(known, default=None)

    def append[
        E: (
            Delivered,
            ConfigApplied,
            RetentionForced,
            SeriesDropped,
            HAConfigApplied,
            CheckQuarantined,
            DeliveryFailing,
            DeliveryRestored,
            SegmentCompacted,
        )
    ](self, event: E) -> list[Recorded[E]]:
        """Write a fact; a drop's record(s) each followed by its catalog entry.

        `pack_fact` splits and encodes everything first, so a fact that
        can't be written is a ValueError before anything is. So is a
        SegmentCompacted that doesn't commit the open, sealed compaction
        exactly (_check_compacted), and a RetentionForced that doesn't name
        exactly the oldest closed segment in the manifest. Once written,
        either changes the manifest (_advance): a recovery derives it from
        the same facts the same way.
        """

        def _check_compacted(event: SegmentCompacted) -> None:
            """ValueError unless `event` commits the open compaction: its segment, sealed,
            with the sealed `.col`'s hash and size and the segment's end, a closed
            segment in the manifest not compacted before.

            Checked before it is written: recovery refuses a log whose fact names a
            segment twice, has another end, or names a `.col` that is missing,
            unfinished or of another hash, so writing one would turn a caller's bug
            into a log that never starts again. Options were checking only the
            segment (start, end, not named: what this did, leaving the hash to the
            store, which recovery then trusted to have got it right) or everything
            recovery will check (this).
            """
            # The manifest's rules first, the ones recovery applies to the fact
            # too (_manifest_refusal): a closed segment, listed, of that end,
            # not compacted already (a retention fact may have removed it).
            if (refusal := _manifest_refusal(self._manifest, event)) is not None:
                raise ValueError(refusal)
            c = self._compaction
            if c is None or c.start != event.start or c.sealed is None:
                raise ValueError(
                    f"SegmentCompacted names segment {event.start}, which has no sealed compaction"
                )
            if event.physical_hash != c.sealed:
                raise ValueError(
                    f"SegmentCompacted of segment {event.start}: not its sealed .col's hash"
                )
            if event.size != c.size:
                raise ValueError(
                    f"SegmentCompacted of segment {event.start}: {event.size} bytes, "
                    f"not its sealed .col's size ({c.size})"
                )

        def _append_drop(lsn: int, series_ids: Sequence[SeriesId]) -> None:
            catalog, _ = self._ready()
            catalog.append(RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, series_ids))
            self._cataloged.add(lsn)
            self._drops[lsn] = tuple(series_ids)

        match event:
            case SegmentCompacted():
                # Passed: only a parameter carries the narrowed type into a closure.
                _check_compacted(event)
            # Checked before it is written, as a SegmentCompacted is: recovery
            # refuses a log whose RetentionForced doesn't name the oldest entry,
            # so writing one would make a log that never starts again.
            case RetentionForced():
                if (refusal := _manifest_refusal(self._manifest, event)) is not None:
                    raise ValueError(refusal)
            case _:
                pass  # no other fact changes the manifest before it is written
        out = []
        for rtype, payload, part in pack_fact(event):
            lsn = self._write(rtype, payload)
            if isinstance(part, SegmentCompacted):
                self._facts[part.start] = part
            if isinstance(part, SegmentCompacted | RetentionForced):
                _advance(self._manifest, part)
            if isinstance(part, SeriesDropped):
                # WAL first, then the catalog, record by record, as for
                # definitions (append_encoded) and for the same reason: a
                # crash in between leaves a catalog that lags, which
                # recovery repairs, never one holding a drop the log
                # doesn't. Per record, not once after all of them: a crash
                # between the records of a split drop then leaves each
                # durable record cataloged or repairable, and nothing else.
                _append_drop(lsn, part.series_ids)
            out.append(Recorded(lsn, part))
        return out

    def next_series_id(self) -> int:
        """No new series may get an ID below this (docs/adr/0030); once recovered.

        The larger of the current generation's header and one above every
        ID recovery met.
        """
        self._ready()
        return self._next_series_id

    def audit(self, entries: Sequence[Audited]) -> None:
        """Append what the store's last write made auditable, synced, then note that
        the audit has reached the log's end (docs/adr/0031).

        WAL first, then the audit: the store calls this after its write is
        durable and before the caller hears of it, with an empty list when
        nothing in the write is auditable. Entries the audit already holds
        are skipped (AuditLog.append), so recovery's catch-up is this call too.
        """
        _, audit = self._ready()
        audit.append(entries)
        self._audited = self._active.end

    def audited_to(self) -> int:
        """The audit's last SOURCE_LSN (-1: none): recovery re-derives from there."""
        return self._opened()[1].last

    def read_audit(self) -> Iterator[AuditEntry]:
        """Every audit entry, in file order."""
        return self._opened()[1].read()

    def roll(self, snapshot: Callable[[int], Snapshot]) -> bool:
        """Start a new segment at LSN L, beginning with `snapshot(L)`, if the active
        one's events reached the size limit (docs/adr/0027).

        Called by the store between batches, never inside one, so a segment
        may exceed the limit by one batch. Options were cutting inside a
        batch (a record could not span files anyway, and a batch's records
        would sit in two segments) or a hard cap (rejecting or splitting
        batches early); the limit is a target for retention's granularity,
        not a quota, so the simplest rule won.

        The limit counts the events only, not the header and snapshot: a
        snapshot bigger than the limit would otherwise roll after every
        batch, a segment per batch each carrying the whole state. A file is
        then its snapshot plus about `segment_size`.

        The new segment's snapshot names every closed segment, the one this
        closes last (its manifest, see `manifest`). The log fills that
        section, not the store: only the log knows its segments, their
        hashes and sizes. Options were the store asking the log for it in
        its `snapshot` callable (two places that build one snapshot, and a
        store that could pass the wrong one) or this. The entry is added to
        the log's manifest only once the new segment's snapshot is durable:
        a roll that fails before (a crash, or a snapshot the codec refuses,
        ValueError before anything is written) leaves the manifest as the
        newest snapshot and its facts say it is.
        """
        self._ready()
        old = next(reversed(self._files))
        start = self._active.end
        if start - self._events_start < self._segment_size:
            return False
        # A `.seg` holds exactly its records' bytes (base_of), so its size is
        # its range: what the medium will report for it.
        closing = ManifestEntry(
            old,
            start,
            self._hash.digest(),
            compacted=False,
            physical_hash=None,
            newest_timestamp=self._newest[old],
            size=start - old,
        )
        head = replace(snapshot(start), manifest=(*self._manifest.values(), closing))
        self._start_segment(start, closing.chain_hash, head)
        self._manifest[old] = closing
        return True

    def _start_segment(self, start: int, prev_hash: bytes, snapshot: Snapshot) -> None:
        """Header, snapshot and its end, each synced; only then does the segment
        take events. A crash before the end leaves a newest segment without
        one, which recovery deletes (it holds no events)."""
        if snapshot.lsn != start:
            raise ValueError(f"snapshot at {snapshot.lsn} for a segment at {start}")
        payloads = snapshot_codec.encode(snapshot)  # ValueError before anything is written
        file = self._medium.open(segment_name(start), start)
        list(file.recover())  # empty; sets its end
        hasher = hashlib.sha256()
        records = [
            (
                RecordType.SEGMENT_HEADER,
                encode_segment_header(SegmentHeader(self._log_id, start, prev_hash)),
            ),
            *((RecordType.SNAPSHOT, p) for p in payloads),
            (RecordType.SNAPSHOT_END, b""),
        ]
        for rtype, payload in records:
            hash_record(hasher, file.append(rtype, payload), rtype, payload)
        self._files[start] = file
        self._newest[start] = None
        self._hash = hasher
        self._events_start = file.end

    def segments(self) -> list[SegmentInfo]:
        """Retained segments, oldest first; the last one is active.

        A `.col`'s newest sample time is its index's (ColIndex.max_ts): the
        same samples, so the same number, kept in `_newest` as for a `.seg`.
        Options were reading the index here (a read per segment per roll)
        or once at recovery (a second read of every `.col`, whose events
        recovery decodes anyway); this is what `_saw` already keeps.
        """
        starts = list(self._files)
        ends = [*starts[1:], self._active.end]
        return [
            SegmentInfo(s, e, self._name(s), self._newest[s], s in self._cols)
            for s, e in zip(starts, ends, strict=True)
        ]

    def _name(self, start: int) -> str:
        return compacted_name(start) if start in self._cols else segment_name(start)

    def manifest(self) -> tuple[ManifestEntry, ...]:
        """The closed segments retained now, oldest first, as the next roll writes them
        into its snapshot (docs/adr/0042, "The manifest: a snapshot section").

        Not `segments()`: a segment whose RetentionForced is durable has left
        the manifest though its file may wait for its delete (the store's
        next step, or the next start's _delete_up_to), and the active
        segment is in no manifest until a roll closes it.
        """
        return tuple(self._manifest.values())

    def _expected_file(self, entry: ManifestEntry) -> tuple[str, int]:
        """The name and size the medium must hold for a manifest entry: its `.col`
        once compacted, its `.seg` otherwise, at the entry's size.

        One method, so a reference log that keeps the `.seg` of a compacted
        segment (tests/stores.py's KeepingLog) overrides only this, as it
        does `_check_compacted` and `_resolve_compacted`.
        """
        name = compacted_name(entry.start) if entry.compacted else segment_name(entry.start)
        return name, entry.size

    @property
    def log_id(self) -> bytes:
        """Which log this is (LOG_ID_SIZE bytes, in every header); once recovered.

        What a `.col` is built with: the builder refuses a segment of
        another log, and recovery a `.col` of one.
        """
        self._ready()
        return self._log_id

    def hot_tail_start(self) -> int:
        """The start of the newest closed segment, or of the active one if none is
        closed: the hot tail, what checks warm up from (docs/adr/0040, "The hot
        tail": by position)."""
        starts = list(self._files)
        return starts[-2] if len(starts) > 1 else starts[-1]

    def compactable(self) -> int | None:
        """The oldest segment to compact: closed, older than the newest closed one
        (the hot tail stays a `.seg`), not compacted yet; None if there is
        none, or while a compaction is open (one at a time).

        Oldest first, so a backlog (segments written before compaction, or
        a builder slower than the rolls) drains in order, and retention,
        which deletes oldest first, meets compacted segments first.
        """
        if self._compaction is not None:
            return None
        # A segment longer than a `.col` may hold (compacted.MAX_COL_SPAN)
        # stays a `.seg`: skipped, not refused, so the ones after it still
        # compact. A segment's end is the next one's start.
        starts = list(self._files)
        return next(
            (
                s
                for s, end in zip(starts[:-2], starts[1:-1], strict=True)
                if s not in self._cols
                and s not in self._facts
                and end - s <= compacted.MAX_COL_SPAN
            ),
            None,
        )

    def begin_compaction(self, start: int) -> None:
        """Create segment `start`'s `.col`, empty, beside its `.seg`; ValueError
        unless `start` is the compactable one."""
        self._ready()
        if start != (compactable := self.compactable()):
            raise ValueError(f"segment {start} is not the compactable one ({compactable})")
        # Holds by construction: recovery deletes every `.col` no fact names,
        # one job is open at a time, and an abort or a delete removes its
        # file. Checked anyway, before the file is opened: a `.col` already
        # there would get the builder's records after whatever it holds, and
        # its seal checks only the records this log appended. RuntimeError,
        # not WALCorrupted, as for delete_segment's guards: the file is not
        # known to be damaged, this code is wrong. Options were opening it
        # and checking it holds no record (a recover, which on a disk may
        # cut a torn tail: a change to a file this code can't account for)
        # or this, a listing.
        name = compacted_name(start)
        if name in self._medium.names():
            raise RuntimeError(f"{name} already holds something; no job may write to it")
        file = self._medium.open(name)
        list(file.recover())  # a new file: no records; sets its end
        self._compaction = TenantLog.Compaction(start, file)

    def _open_compaction(self) -> TenantLog.Compaction:
        if self._compaction is None:
            raise ValueError("no compaction is open")
        return self._compaction

    def write_compaction(self, records: Sequence[tuple[int, bytes]]) -> None:
        """Append (type, payload) records, as the builder made them, to the open `.col`.

        In slices, between batches, so no batch waits behind a whole
        segment's writes (docs/adr/0040, "Who builds, who writes, who
        commits"). Nothing after
        COL_END: ValueError, before anything of the slice is written.

        Each append is synced, as every append on the medium is (one sync
        per record, docs/adr/0003): the medium has no unsynced append, and
        the `.col` is a record file so as to need no new medium capability
        (docs/adr/0040). Options were an
        unsynced append plus one sync at the seal (a capability both media,
        FileOps and the sweeps would have to model) or this, which costs a
        sync per `.col` record: 13 to 14 for an 8 MiB segment of real data
        (about 46 at the 64 MiB default, extrapolated), between batches
        (docs/adr/0040, "Measurements").
        """
        c = self._open_compaction()
        if c.end is not None or any(t == RecordType.COL_END for t, _ in records[:-1]):
            raise ValueError(f"records after the end of segment {c.start}'s .col")
        for rtype, payload in records:
            offset = c.file.append(rtype, payload)
            c.size += HEADER_SIZE + len(payload)
            if c.first is None:
                c.first = (offset, rtype, payload)
            # The physical hash over every record before COL_END, as written
            # (compacted.py): kept here, from the offsets this file gave, so
            # the seal checks the file without reading it back.
            if rtype == RecordType.COL_END:
                c.end = payload
            else:
                hash_record(c.hash, offset, rtype, payload)

    def seal_compaction(self) -> tuple[bytes, int]:
        """The open `.col`'s physical hash and size in bytes, once it is complete: its
        last record COL_END, carrying the hash of the records before it as this
        log wrote them. CompactionFailed otherwise (the builder's records, not
        the medium, are wrong; the `.seg` stays, and the caller aborts).

        Durable already: each record was synced as it was appended (see
        write_compaction), so the seal is a check, not a sync. The size is
        what this log counted as it appended (HEADER_SIZE plus the payload,
        per record), not a read of the medium: what its SegmentCompacted
        then says, and what a start checks the file against.
        """
        c = self._open_compaction()
        # No first record means nothing appended, so no end either: one refusal.
        if c.end is None or c.first is None:
            raise CompactionFailed(f"the .col of segment {c.start} has no end")
        try:
            stored = compacted.end_hash(c.end)
        except WALCorrupted as error:
            raise CompactionFailed(
                f"the .col of segment {c.start} has a bad end: {error}"
            ) from None
        if stored != c.hash.digest():
            raise CompactionFailed(f"the .col of segment {c.start} does not hash to its end")
        # The segment the builder read is the one the manifest lists: its
        # chain hash, which the `.col`'s header carries, is the entry's. A
        # local start never read a segment older than the hot tail (it
        # checked name, form and size), and the builder's child is often its
        # first reader: a same-size replacement (another history's segment)
        # would otherwise be committed as this segment and its `.seg`
        # deleted, the damage then found only by `verify`. Refused, the job
        # is aborted and the `.seg` stays, for `verify` to name. Options
        # were checking at the fact's append (_check_compacted: a caller's
        # bug there, a ValueError, where this is the data's), leaving it to
        # `verify` (what this did) or this, with both hashes at hand.
        try:
            chain = compacted.read_header(c.first).chain_hash
        except WALCorrupted as error:
            raise CompactionFailed(f"the .col of segment {c.start}: {error}") from None
        listed = self._manifest.get(c.start)
        if listed is None:
            # A RetentionForced removed it since begin: the store cancels the
            # job with the delete (TimeSeriesStore._delete_segment), so only
            # a caller driving the log alone gets here.
            raise CompactionFailed(f"segment {c.start} left the manifest: nothing to commit")
        if chain != listed.chain_hash:
            raise CompactionFailed(
                f"the .col of segment {c.start} is of another segment: "
                "its chain hash is not the one the manifest lists"
            )
        c.sealed = stored
        return stored, c.size

    def retire_segment(self, start: int) -> None:
        """Delete segment `start`'s `.seg` once its sealed `.col` is committed by a
        durable SegmentCompacted with the `.col`'s hash; reads of the segment go
        through its `.col` (compacted.expand) from then on. ValueError, deleting
        nothing, otherwise.

        The order (docs/adr/0040), which every crash point must survive: the
        `.col` complete and synced, then the fact, then the delete. Checked here,
        not left to the caller: a `.seg` deleted before its fact is durable
        leaves a `.col` that recovery refuses (no fact says it holds).
        """
        c = self._compaction
        if c is None or c.start != start or c.sealed is None:
            raise ValueError(f"no sealed compaction of segment {start}")
        fact = self._facts.get(start)
        if fact is None or fact.physical_hash != c.sealed:
            raise ValueError(f"no durable SegmentCompacted of segment {start} with its .col's hash")
        seg = self._files[start]
        # Switched before the delete, as a catalog generation is (see
        # compact_catalog): a delete that fails leaves a `.seg` for the
        # next recovery to delete by the fact, never a log reading a file
        # it was deleting.
        self._files[start] = c.file
        self._cols.add(start)
        self._unread.discard(start)  # the `.col` was opened and recovered by begin
        self._compaction = None
        seg.close()
        self._medium.delete(segment_name(start))

    def abort_compaction(self) -> None:
        """Close and delete the open `.col`, if any: a failed or cancelled compaction.
        The `.seg` stays, as it is. ValueError, deleting nothing, once its
        SegmentCompacted is durable: committed, the `.col` holds the segment.

        A fact without its `.col` is a log recovery refuses, so a caller that
        aborts on any failure (a failed retire, say) must not get there.
        Options were letting the abort go ahead (a log that never starts
        again) or ignoring it silently (the caller would believe the `.col`
        gone); a raise says what happened. What remains is to retire.
        """
        if (c := self._compaction) is None:
            return
        if c.start in self._facts:
            raise ValueError(f"the compaction of segment {c.start} is committed; retire it")
        self._compaction = None
        c.file.close()
        self._medium.delete(compacted_name(c.start))

    def size(self) -> int:
        """Bytes on the medium, every segment and the catalog: what a disk limit counts."""
        # The catalog too: a limit that left it out would not be what the
        # disk holds. It grows with every series defined and shrinks as
        # dropped ones leave it (compact_catalog), so churn that drops its
        # series levels off; series that are never dropped still add up,
        # and past the limit every roll deletes every closed segment
        # (docs/adr/0029, docs/adr/0030).
        #
        # Not the audit (docs/adr/0031): it is never deleted, so a limit
        # counting it could only be met by deleting segments ever faster,
        # until every roll deleted every closed one. Options were counting
        # it (the limit is then "the disk", until the audit alone exceeds
        # it) or this: the limit bounds what retention can act on.
        return sum(self._medium.size(name) for name in self._medium.names() if name != AUDIT)

    def delete_segment(self, start: int) -> None:
        """Delete the oldest closed segment, whichever form holds it (and a `.col`
        of it being written), once a durable RetentionForced has removed it from
        the manifest; its series live on in the catalog.

        A segment this process read is read once more, here, for the catalog
        check below (one it never read, it deletes unread); the store needs
        nothing of it (the fact's dispatch trimmed its memory,
        SeriesRegistry.apply). A damaged segment raises WALCorrupted before
        anything is deleted: a `.seg` as its read finds it (every record's
        CRC and decoding), a `.col` as `compacted.skim` does (its physical
        hash, its layout and index order, RECORDS and FRAME), no block
        decoded."""
        if start == next(reversed(self._files)):
            raise ValueError("the active segment can't be deleted")
        # Oldest only: deleting one in the middle would leave a gap, and a gap
        # is what recovery reads as lost data.
        if start != next(iter(self._files)):
            raise ValueError(f"only the oldest segment can be deleted, not {start}")
        # docs/adr/0042, "Every deletion is a fact before its file goes": every deletion
        # is a durable fact before the file goes, a RetentionForced whose
        # append removed the segment from the manifest. A segment still
        # listed has no such fact, and a crash after its delete would leave a
        # log whose manifest names a file that is gone, which recovery
        # refuses. A raise, not an assert, for the reason below; RuntimeError
        # because the caller, not the files, is wrong.
        if start in self._manifest:
            raise RuntimeError(
                f"segment {start} is still in the manifest: no fact says it was deleted"
            )
        # docs/adr/0031, "never behind across a roll": the segment's facts
        # and decisions must be in the audit before the segment goes, or
        # the audit would lose them with it. Holds by construction (the
        # store audits every write before the next roll); a raise, not an
        # assert, for the same reason as below.
        end = list(self._files)[1]
        if self._audited < end:
            raise RuntimeError(
                f"segment {start} ends at {end}, past what the audit has reached ({self._audited})"
            )
        # Holds by construction (WAL, then catalog; recovery reconciles
        # before anything else runs). Checked anyway, with a raise rather
        # than an assert: the delete can't be undone, so the guard must hold
        # under `python -O` too. RuntimeError, not WALCorrupted: if it fails
        # the files are fine and this code is wrong.
        # A drop too: deleting a segment whose drop the catalog lacks would
        # bring its series back from the catalog's definitions (docs/adr/0030).
        #
        # A `.col` is skimmed, not expanded (compacted.skim): its definitions
        # and drops from RECORDS and FRAME, no block decoded. Retention runs on
        # the writer thread, and deleting an 8 MiB segment's `.col` took 1.66 s
        # there expanded, 0.12 s skimmed, and 0.31 s as a `.seg`
        # (docs/adr/0040, "Measurements"). Options were expanding it (every
        # block checked, at that stall per deleted segment: a late alert, which
        # compaction must never cause) or this: the physical hash still catches
        # damage anywhere in the file, and a block that is forged past it is
        # deleted here anyway (see compacted.skim for what that leaves).
        #
        # A `.seg` is streamed, and only its events other than samples are
        # kept: a list of every decoded sample would take some 264 bytes
        # each on the writer thread (hundreds of MB for a 64 MiB segment),
        # only for the check to look past them.
        #
        # Not for a segment this process never read (`_unread`: a local start
        # checked it against the manifest by name, form and size only). Its
        # catalog check is the full read's, `verify`'s, as every catalog check
        # of a segment older than the hot tail is (docs/adr/0042, "The local start").
        # Options were reading it here, strictly (a segment damaged inside at
        # its right name, form and size then fails the writer at its TTL
        # deletion, and every later start too, once its fact is durable: a log
        # that can't start over a segment its own fact says is gone, and a
        # start that refuses after its repairs ran) or this. What it gives up:
        # the uncataloged-definitions guard holds only for the segments this
        # process read; the catalog, reconciled from the WAL at every start
        # since the segment was written, holds them by construction.
        events: list[Recorded[DomainEvent]] = []
        if start not in self._unread:
            file = self._files[start]
            if start in self._cols:
                events = compacted.skim(file.read()).events
            else:
                events = [
                    r
                    for r in _decode_all(file.read(start))
                    if not isinstance(r.event, SampleAppended)
                ]
        uncataloged = [
            r.lsn
            for r in events
            if isinstance(r.event, SeriesDefined | SeriesDropped) and r.lsn not in self._cataloged
        ]
        if uncataloged:
            raise RuntimeError(
                f"segment {start} has definitions or drops the catalog lacks: {uncataloged}"
            )
        # Retention wins over compaction (docs/adr/0040, "Retention cancels an
        # open job"). Both forms go, in the order recovery accepts after a
        # crash between the two deletes: the form that doesn't hold the segment
        # first. Without its fact that is the `.col` (a `.col` left alone, no
        # fact, is refused); with the fact durable but the `.seg` not yet
        # retired, the `.seg` (a fact left without its `.col` is refused), so
        # it is retired first.
        c = self._compaction
        if c is not None and c.start == start:
            if start in self._facts:
                self.retire_segment(start)
            else:
                self.abort_compaction()
        name = self._name(start)
        self._files.pop(start).close()
        del self._newest[start]
        self._cols.discard(start)
        self._facts.pop(start, None)
        self._unread.discard(start)
        self._medium.delete(name)

    def compact_catalog(self, next_series_id: int) -> bool:
        """Write the catalog's next generation without the series that can leave;
        False, writing nothing, if none can (docs/adr/0030).

        A series can leave once the oldest retained segment starts after
        its drop: every record of a series lies at or before its drop, so
        no retained segment holds anything of it, and nothing on the medium
        needs its definition to be read. Its drop entry leaves with it.
        Options were earlier (as soon as it is dropped: a retained segment
        would then hold samples recovery can't decode, of a series it no
        longer knows) or this.

        `next_series_id` goes in the new header, from the caller (the store
        passes its registry's counter; the log doesn't know the registry):
        once the highest ID has left, the header is all that keeps it from
        being handed out again. ValueError, before anything is written, if
        it isn't above every ID the generation holds.

        Generations rather than rewriting the file in place: a new file is
        written in full and synced, and only then is the old one deleted.
        A crash in between leaves two, and recovery takes the newest whole
        one. Options were a `Medium.replace` (write, fsync, rename, fsync
        the directory: one catalog always, but an atomic primitive every
        medium must provide, the in-memory one simulate with its crashes,
        and object storage has none) or carrying definitions in segment
        snapshots (rejected in docs/adr/0025). This needs only what Medium
        has, the pattern of SNAPSHOT_END.
        """
        catalog, _ = self._ready()
        first = next(iter(self._files))
        leaving = {lsn for lsn in self._drops if lsn < first}
        if not leaving:
            return False
        gone = {series_id for lsn in leaving for series_id in self._drops[lsn]}
        entries = _generation_entries(catalog.read())
        held = [e.series_id for _, e in entries if isinstance(e, SeriesDefined)]
        if next_series_id <= max(held, default=-1):
            raise ValueError(f"next series ID {next_series_id}, yet series {max(held)} exist")
        kept = [
            (lsn, entry)
            for lsn, entry in entries
            if lsn not in leaving
            and not (isinstance(entry, SeriesDefined) and entry.series_id in gone)
        ]
        old = catalog_name(self._generation[0])
        lsn = self._active.end
        # A generation is named by the log's end when it is written, so a
        # second compaction with nothing logged since would write into the
        # file it replaces, and a crash there would leave no whole catalog.
        # The store never does that (a compaction follows a roll, which
        # logs a snapshot); a caller that does is a bug, stopped before
        # anything is written. Options were naming generations by a
        # counter (a second name to keep in step with the log's LSNs, which
        # recovery orders by) or this.
        if lsn == self._generation[0]:
            raise RuntimeError(f"a generation at LSN {lsn} is the current one")
        file = self._write_generation(lsn, next_series_id, kept)
        # Switched before the old file's delete: the new generation is the
        # catalog from the moment its end is durable, so a delete that
        # fails (an I/O error, not a crash) leaves a stale file for the next
        # recovery, never a log still appending to the file it was deleting.
        catalog.close()
        self._catalog, self._generation = file, (lsn, next_series_id)
        self._cataloged = {lsn for lsn, _ in kept}
        for drop in leaving:
            del self._drops[drop]
        self._next_series_id = max(self._next_series_id, next_series_id)
        self._medium.delete(old)
        return True

    def _write_generation(
        self,
        lsn: int,
        next_series_id: int,
        entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
    ) -> RecordFile:
        """A whole generation, each record synced: header, base, then its end."""
        file = self._medium.open(catalog_name(lsn))
        list(file.recover())  # a new file: no records; sets its end
        header = CatalogHeader(self._log_id, next_series_id)
        file.append(RecordType.CATALOG_HEADER, encode_catalog_header(header))
        hasher, count = hashlib.sha256(), 0
        for rtype, payload in _catalog_records(entries):
            hash_record(hasher, file.append(rtype, payload), rtype, payload)
            count += 1
        file.append(RecordType.CATALOG_END, encode_catalog_end(count, hasher.digest()))
        return file

    def recover(self) -> tuple[Snapshot, Iterator[Recorded[DomainEvent]]]:
        """The newest segment's snapshot, and the events the store replays (what
        `replay` gives from the first of `replay_starts()`), checked as read.

        Done here, before returning: the catalog's newest complete
        generation is read and checked (_open_catalog), or the first one
        created with the log id for a new log; a newest segment without a
        whole snapshot (a crash during a roll; it holds no events) is
        deleted, after making sure the segment before it has one; a log
        without segments gets its first, beginning with the empty snapshot;
        and the first replayed segment's snapshot is read (strictly, as a
        closed segment is), kept for `first_snapshot()`: the store seeds the
        HA leaders from it before it replays (docs/adr/0034).

        Which segments are replayed (docs/adr/0042, "The local start, step by
        step"): by default
        the hot tail alone, H and A, and each older one is checked against
        A's manifest, advanced by the hot tail's facts, by name, form and
        size, without being read (_check_files); its file is recovered only
        when something reads it (_file). With `full_read`, every retained
        segment from the oldest: the oracle a local start is held to.

        Then, lazily: the catalog's definitions and drops below the first
        replayed segment, in LSN order, then each replayed segment's events,
        oldest first, all held to the rules of a series' life (_Lineage).
        While the segments are read each is checked: its header names this
        log and its start, its records follow the frame, a closed one ends
        where the next begins, and its hash is the next one's PREV_HASH; the
        first one's PREV_HASH is the chain hash its own snapshot's manifest
        lists last (_predecessor). The HA leader changes are held to the
        leaders replayed from the first snapshot (TenantLog.Leaders), and every later
        replayed segment's snapshot is decoded in full and its HA section
        and manifest compared with that replay. A compacted segment is read
        through its `.col` (expanded, its hashes checked) when it is
        replayed and has no `.seg`; once every segment was read, the
        SegmentCompacted facts, and the manifest for the segments not read,
        settle which form holds a segment that has a `.col` or is named by
        one (_settle_forms). The repairs (definitions and drops the catalog
        lacks appended, the torn tails cut, the catalog's other generations
        and a segment's form that doesn't hold it deleted) wait for
        finish_recovery, after every event was read and the reader refused
        nothing, so a refused log is left exactly as it was found.
        """

        # The phases: the medium's names checked before anything is opened; the
        # catalog and the audit opened (their closures halfway down); the newest
        # snapshot found; the segments the replay reads, and the first one's head.
        def _starts(names: Iterable[str], suffix: str) -> set[int]:
            """The starts of the files in wal/ with this suffix."""
            return {
                int(name[len(_SEGMENT_PREFIX) : -len(suffix)])
                for name in names
                if name.startswith(_SEGMENT_PREFIX) and name.endswith(suffix)
            }

        def _head(start: int, *, strict: bool) -> Snapshot | None:
            """A segment's snapshot, or None if the segment ends before its end."""
            with _in_segment(start):
                if start in self._cols:
                    # The segment's head is in its `.col` verbatim, after COL_HEADER
                    # (docs/adr/0040, "The `.col` is a record file"): read as a
                    # `.seg`'s, without expanding the rest. A `.col` is always read
                    # strict: it is whole, or refused.
                    reader = SegmentReader(self._col_records(self._files[start], start)[1:])
                else:
                    # Not cut: the newest segment is read again by _replay, or deleted.
                    reader = SegmentReader(self._files[start].recover(strict=strict, cut=False))
                head = reader.read_head()
                if reader.header is not None:
                    # A partial segment too: one of another log is never deleted as ours.
                    self._check_header(reader.header, start)
                if head is None:
                    return None
                snapshot = snapshot_codec.decode(head.snapshot)
                if snapshot.lsn != start:
                    raise WALCorrupted(f"segment {start} holds a snapshot of LSN {snapshot.lsn}")
                return snapshot

        names = self._medium.names()
        # A segment is a `.seg`, a `.col`, or both (a compaction not yet
        # settled): read from the `.seg` while there is one (docs/adr/0040,
        # "Recovery": both hold the same records, and only a fact read later
        # says which holds), through its `.col` otherwise. Which one holds is
        # settled once the whole log was read (_settle_forms).
        segs, cols = _starts(names, _SEGMENT_SUFFIX), _starts(names, _COL_SUFFIX)
        starts = sorted(segs | cols)
        # Only a closed segment is ever compacted: a newest one without a
        # `.seg` is damage. Before anything is opened (a `.col` opened as a
        # segment would be a new, empty one beside it).
        if starts and starts[-1] not in segs:
            raise WALCorrupted(f"the newest segment, {starts[-1]}, is compacted")
        generations = sorted(
            int(name[len(_CATALOG_PREFIX) : -len(_CATALOG_SUFFIX)])
            for name in names
            if name.startswith(_CATALOG_PREFIX) and name.endswith(_CATALOG_SUFFIX)
        )
        # Before opening one, which would create it: a refused log is left as found.
        if starts and not generations:
            raise WALCorrupted("segments without a catalog")
        # The audit is written right after the first catalog generation and
        # before the first segment, and never deleted (docs/adr/0031): with
        # segments it is there, and without a catalog it can't be.
        audited = AUDIT in names
        if starts and not audited:
            raise WALCorrupted("segments without an audit log")
        if audited and not generations:
            raise WALCorrupted("an audit log without a catalog")

        def _refuse_audit_of_another_log() -> None:
            """WALCorrupted if the audit holds anything, when the log is about to be
            created (again): its first segment begun, the audit's header written.

            The audit's first entry comes only after the first segment's
            snapshot is durable, so an audit with an entry, or a write begun,
            beside no begun segment describes a log that is gone. Checked here,
            before the log is created, and not by _replay's "audit leads the
            log" (as first written): that came after segment 0 was created,
            and an audit whose entries happened to fall below the new
            segment's end would pass it, so a refused start changed the medium
            and a wrong audit could be accepted.
            """
            if self._audit is not None and not self._audit.empty:
                raise WALCorrupted("an audit log with entries but no segments")

        def _open_audit() -> AuditLog:
            self._audit = audit = AuditLog(self._medium.open(AUDIT))
            audit.recover(self._log_id)
            return audit

        def _open_catalog() -> dict[int, SeriesDefined | CatalogDrop]:
            """Open the newest complete generation and return its entries, checked;
            {} with no catalog opened for a log that has none yet.

            docs/adr/0030. A generation is complete once its CATALOG_END is
            durable, as a segment's head is once its SNAPSHOT_END is. A newer
            one without it is a crash while it was written, and an older one a
            crash before the old file's delete: both are left for _replay to
            delete once every check has passed.
            """
            partial: list[tuple[int, list[tuple[int, int, bytes]]]] = []
            for lsn in reversed(generations):
                file = self._medium.open(catalog_name(lsn))
                # Not cut: the chosen one is cut at the end of _replay, the
                # others are deleted there.
                records = list(file.recover(cut=False))
                if any(rtype == RecordType.CATALOG_END for _, rtype, _ in records[1:]):
                    break
                file.close()
                partial.append((lsn, records))
            else:
                # The first generation is written before the first segment and
                # the audit (docs/adr/0031), so with either, or with a later
                # generation, one was finished: without it the catalog was lost
                # or damaged. Refused here, before the delete below: the audit's
                # checks come later, and a refusal must leave the log as found.
                if starts or audited or list(generations) not in ([], [0]):
                    raise WALCorrupted("no complete catalog generation")
                # A crash creating the log, before its first generation's end:
                # nothing refers to it yet, so the log starts again, with a new id.
                if self._read_only:
                    raise LogNotCreated(
                        "the log is not created yet: no complete catalog generation"
                    )
                for lsn in generations:
                    self._medium.delete(catalog_name(lsn))
                return {}
            header, catalog = read_generation(lsn, records)
            self._log_id = header.log_id
            # The stale older ones too, read only for their header: those are
            # deleted at the end of _replay as well. Only the header, not to the
            # end: a non-strict recover() read whole syncs the file (a drive
            # flush), for a file about to be deleted. Options were
            # strict=True (no sync, but it still reads the whole file, and
            # refuses the start over damage in a file of which only the header
            # matters), or stopping after the first record (this). A
            # partial newer one, above, is still read to its end: only its end
            # says it has no CATALOG_END, and that sync happens once, on the
            # start after a crash in a compaction.
            stale = []
            for older in (g for g in generations if g < lsn):
                held = self._medium.open(catalog_name(older))
                head = held.recover(cut=False)
                stale.append((older, list(itertools.islice(head, 1))))
                head.close()
                held.close()
            for other, begun in (*partial, *stale):
                # As for a partial newest segment: one of another log is never
                # deleted as ours. A crash before its header leaves no records.
                if begun and decode_catalog_header(*begun[0][1:]).log_id != self._log_id:
                    raise WALCorrupted(f"catalog generation {other} belongs to another log")
            self._catalog, self._generation = file, (lsn, header.next_series_id)
            self._stale = [catalog_name(g) for g in generations if g != lsn]
            return catalog

        catalog = _open_catalog()
        if audited:
            audit = _open_audit()
            if starts and not audit.headed:
                raise WALCorrupted("audit log without its header")
        self._cataloged = set(catalog)
        self._drops = {
            lsn: entry.series_ids
            for lsn, entry in catalog.items()
            if isinstance(entry, CatalogDrop)
        }
        self._files = {
            s: self._medium.open(segment_name(s), s)
            if s in segs
            else self._medium.open(compacted_name(s))
            for s in starts
        }
        self._cols, self._beside, self._found = cols - segs, cols & segs, {}
        self._newest = dict.fromkeys(starts)

        snapshot = _head(starts[-1], strict=False) if starts else None
        if starts and snapshot is None:
            # Checked before anything is deleted: the segment before it must
            # begin with a whole snapshot, or the only segment must be the
            # log's first with nothing cataloged (a crash creating the log).
            if len(starts) > 1:
                snapshot = _head(starts[-2], strict=True)
                if snapshot is None:
                    raise WALCorrupted(f"segment {starts[-2]} has no complete snapshot")
            elif starts[0] != 0 or catalog:
                raise WALCorrupted(f"the only segment, {starts[0]}, has no complete snapshot")
            else:
                _refuse_audit_of_another_log()
            dropped = starts.pop()
            self._files.pop(dropped).close()
            del self._newest[dropped]
            if starts:
                # Deleted once every older segment has passed its checks and
                # the reader its own (finish_recovery): a refused log is left
                # as found, this file too. Only events would make it matter,
                # and it has none.
                self._dropped = dropped
            elif self._read_only:
                raise LogNotCreated(
                    "the log is not created yet: segment 0 has no complete snapshot, "
                    "and nothing was ever acknowledged in it"
                )
            else:
                # The log's first segment, about to be created again under
                # the same name; nothing older to check first.
                self._medium.delete(segment_name(dropped))
        if snapshot is None:
            if catalog:
                lsn = min(catalog)
                raise _stray(lsn, catalog[lsn])
            _refuse_audit_of_another_log()
            if self._read_only:
                raise LogNotCreated("the log is not created yet: no segment")
            if self._catalog is None:
                # A new log: nothing in it can refuse it, so its first
                # generation is written now, before its first segment.
                self._log_id = self._new_log_id()
                self._catalog = self._write_generation(0, 0, [])
            # Then the audit's header, if a crash came before it was durable.
            audit = _open_audit() if self._audit is None else self._audit
            audit.finish(self._log_id)
            snapshot = empty_snapshot(0)
            self._start_segment(0, _NO_HASH, snapshot)
        # docs/adr/0042, "The local start, step by step": what the replay reads. A
        # local start reads the hot tail, H and A, and no older segment: start
        # time and memory no longer grow with the TTL, and once older
        # segments are cold (stage 2) a start fetches none of them. Of each
        # older segment it knows what A's snapshot lists (its manifest): its
        # newest sample time (what retention deletes by), its form, and, for
        # a `.col`, the fact that committed it. The files are checked against
        # that manifest, advanced by the hot tail's facts, at the end of the
        # replay (_check_files): name, form and size.
        #
        # What a local start no longer checks, and `verify` (the full read,
        # `full_read=True`) does: an older segment's records (its frames,
        # its chain hash, a `.col`'s physical hash), so one replaced by
        # another of the same size passes the start; the catalog against
        # the older segments (docs/adr/0042, "What a local start trusts");
        # and every older snapshot's HA section and manifest against the
        # replay (docs/adr/0034). The hot tail's are checked as before.
        retained = list(self._files)
        self._replayed = retained if self._full_read else retained[-2:]
        self._unread = set(retained) - set(self._replayed)
        listed = {e.start: e for e in snapshot.manifest}
        self._listed = {s: listed[s] for s in self._unread if s in listed}
        for start in self._unread:
            # None for a file the manifest doesn't list: refused at the end
            # of the replay, unless a fact in the active segment deleted it.
            entry = self._listed.get(start)
            self._newest[start] = None if entry is None else entry.newest_timestamp
        # docs/adr/0034. The first replayed segment's snapshot too, now,
        # before any event: the store seeds HA leaders and each series'
        # newest sample from it before it replays, and _replay checks every
        # leader change from it. Strictly, as _replay reads a closed segment;
        # only its head is read here. In a local start that is H's: the HA
        # seed is trusted as every other snapshot field is (docs/adr/0042,
        # "What a local start trusts"), and `verify` checks it against the
        # snapshots before it.
        first = self._replayed[0]
        if first == next(reversed(self._files)):
            self._first = snapshot
        elif (head := _head(first, strict=True)) is None:
            raise WALCorrupted(f"segment {first} has no complete snapshot")
        else:
            self._first = head
        return snapshot, self._replay(catalog)

    def gone(self) -> dict[int, tuple[str, bool]]:
        """Once a read-only full read was read whole: each segment it read whose
        file went after it was opened, by start: the name the manifest it ended
        with expects, and whether what it read was the segment's `.col`.

        Not refused here: the read checked every record of it (a file opened
        stays readable after its name goes), so the log lost nothing it read.
        Whether a fact explains the deletion is for the caller to ask the log
        as it is now (`verify_log`, which reads the manifest again): the facts
        that explain it may lie past what this read reached.
        """
        return dict(self._gone)

    def first_snapshot(self) -> Snapshot:
        """Once recover was called: the first replayed segment's snapshot, H's in a
        local start, the oldest retained segment's with `full_read`."""
        if self._first is None:
            raise RuntimeError("recover first")
        return self._first

    def catalog_entries(self) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
        """Once recover was called: every entry the catalog's generation holds,
        (LSN, definition or drop), in LSN order, the dropped series' included.

        For a reader that selects series by their labels at an LSN of its own
        (query/application/chart.py, `series_selected`): a series dropped and
        written again has two definitions of the same labels, and an old
        episode means the first. Not `replay`, which gives only the series
        alive below the first segment it replays (_below). The catalog keeps
        a dropped series' definition until its drop's segment is gone
        (docs/adr/0030), as long as any sample of it is retained. As recovery
        read it: it may lag the WAL by the last write (the WAL is written
        first), so a reader adds the replay's own definitions and drops.
        Ready before the replay is read: the catalog is opened by `recover`
        itself, so a reader can know which series it wants as it drains.
        """
        if self._catalog is None:
            raise RuntimeError("recover first")
        return _generation_entries(self._catalog.read())

    def snapshot_of(self, start: int) -> Snapshot:
        """Once recover was called: retained segment `start`'s snapshot, its whole
        head decoded; WALCorrupted, naming the segment, if it has none.

        What a reader asks of the oldest retained segment to know what
        retention deleted: its `last_timestamps` is each series' newest
        sample time before it (query/application/chart.py, `lost_up_to`).

        Through `read`, never a second `recover`: a recover resets the file's
        end until it is read to the end, and a hot-tail segment is read
        again by `read_series`. A segment a local start skipped is recovered
        first (_file), strictly, as any first read of it is. A `.col`'s head
        is its segment's, verbatim, after its COL_HEADER (`recover`'s `_head`), read
        without expanding the rest.
        """
        if self._first is None:
            raise RuntimeError("recover first")
        with _in_segment(start):
            file = self._file(start)
            records = (
                itertools.islice(file.read(), 1, None) if start in self._cols else file.read(start)
            )
            reader = SegmentReader(records)
            if (head := reader.read_head()) is None:
                raise WALCorrupted(f"segment {start} has no complete snapshot")
            return snapshot_codec.decode(head.snapshot)

    def replay_starts(self) -> list[int]:
        """Once recover was called: the starts of the segments the store's replay
        crosses, oldest first: [H, A] in a local start ([A] with no closed
        segment), every retained one with `full_read`. The first is
        `first_snapshot()`'s, and where `replay` starts."""
        if self._first is None:
            raise RuntimeError("recover first")
        return list(self._replayed)

    def replayed_to(self) -> int:
        """Once recover's events were read whole: the LSN just past the last valid
        record, a torn tail not counted (finish_recovery cuts it, which a
        read-only reader never calls)."""
        if self._replayed_to is None:
            raise RuntimeError("read every recovered event first")
        return self._replayed_to

    def _col_records(self, file: RecordFile, start: int) -> list[tuple[int, int, bytes]]:
        """A `.col` that must be whole, read strict, its header checked.

        Strict, as a closed segment: nothing is written to a `.col` after
        its COL_END, so invalid bytes in one recovery keeps are damage, and
        a strict read is not synced (docs/adr/0039), so a start doesn't
        flush the drive once per `.col`.
        """
        records = list(file.recover(strict=True, cut=False))
        if not records:
            raise WALCorrupted(f"the .col of segment {start} is empty")
        self._check_col_header(records[0], start)
        return records

    def _check_col_header(self, record: tuple[int, int, bytes], start: int) -> compacted.ColHeader:
        # As _check_header for a segment's: one of another log is never read
        # or deleted as ours, whole or partial (unknown files are never
        # deleted, docs/adr/0039).
        header = compacted.read_header(record)
        if header.log_id != self._log_id:
            raise WALCorrupted(f"the .col of segment {start} belongs to another log")
        if header.start != start:
            raise WALCorrupted(f"the .col of segment {start} says it starts at {header.start}")
        return header

    def _check_files(self, leftovers: set[int]) -> None:
        """WALCorrupted, naming the segment and the check, unless the files are what
        the manifest says (docs/adr/0042, "Every deletion is a fact before its
        file goes").

        Every entry's file (_expected_file) is there at its size; and every
        closed segment on the medium is listed, but for `leftovers`: those a
        RetentionForced in the active segment removed, whose delete a crash
        cut short and the store's _delete_up_to completes. The other crash
        leftovers were settled before this: a `.col` no fact names and a `.seg`
        beside its committed `.col` (_settle_forms), a newest segment without
        a whole snapshot (recover); none of them is in `_files` as a segment's
        form. Anything else extra or missing is not a crash of ours: a
        segment deleted without its fact (the front cut a chain of hashes
        can't see: the oldest file's PREV_HASH names the cut segment's hash
        as it names any deleted one's), or one put back.

        Called after the replay. With `full_read`, a retained entry's range,
        chain hash and newest time are the read's by construction (each was
        built from the read, and every later snapshot had to agree), and
        what is left to the files is presence and size; read-only too
        (`verify`), a file it read whole and that is gone now goes to `gone`
        instead (_read_whole_beside_a_writer). A local start read
        only the hot tail, so for an older segment presence, form and size
        are all it checks: a segment replaced by another of the same size
        and form passes, and `verify` (the full read) catches it.
        """

        def _read_whole_beside_a_writer(start: int) -> bool:
            """Whether this is `verify`'s read (read-only, full) and it opened, so read
            whole, segment `start`: a file of it gone since is no damage to what
            was read, and goes to `gone` rather than refused here.

            docs/adr/0042, "`gregoreo verify`". A full read
            opens every file before it reads any (recover) and checks the files
            against its manifest only after the last record (_check_files);
            beside `ingest`, retention and compaction delete files in between,
            their facts written to the active segment, often after this read
            passed it, or to a segment it never listed. Options were refusing
            the pass and reading everything again (what this did: a pass longer
            than the hour between two deletions never finished, and after three
            `verify` said "corrupted log"), trusting any file that went (an
            operator's `rm` would pass), or this: the pass stands, and the
            caller holds each such file to the facts read again at the end.
            Never for a start, which holds the directory's lock: nothing else
            deletes under it, so a file gone is a file lost.
            """
            return self._read_only and self._full_read and start in self._files

        names = set(self._medium.names())
        for entry in self._manifest.values():
            name, size = self._expected_file(entry)
            if name not in names and _read_whole_beside_a_writer(entry.start):
                self._gone[entry.start] = (name, entry.start in self._cols)
                continue
            if name not in names or self._medium.size(name) != size:
                raise WALCorrupted(
                    f"segment {entry.start}: the manifest lists {name} of {size} bytes, "
                    "which the medium doesn't hold"
                )
        *closed, active = self._files
        # The active segment is in no manifest, so the loop above never looks
        # for it; a start holds the lock, and nothing removes it. `verify`
        # read it whole and may find it gone: noted as any other segment it
        # read, and held to the log as it is now by the caller, which no fact
        # can satisfy while the log still ends there (_went). Options were
        # not looking (what this did: the active segment rm'ed after the
        # pass read it, its last records lost, and `verify` said all was
        # well) or this.
        name = segment_name(active)
        if _read_whole_beside_a_writer(active) and name not in names:
            self._gone[active] = (name, False)
        for start in closed:
            if start not in self._manifest and start not in leftovers:
                raise WALCorrupted(
                    f"segment {start} is on the medium, yet the manifest doesn't list it "
                    "and no fact in the active segment deletes it"
                )

    def _resolve_compacted(
        self, start: int, *, has_seg: bool, col: ColFound | None, fact: SegmentCompacted | None
    ) -> str:
        """Which form holds segment `start`: "seg" or "col"; WALCorrupted if neither may.

        docs/adr/0040, "Recovery": a durable SegmentCompacted says the `.col`
        holds, and then it must be there, whole and the one the fact names (its
        physical hash); without one, the `.seg` holds, and a `.col` without a
        `.seg` is what no crash of ours leaves (the `.seg` goes only after the
        fact). One method, so a reference log that keeps the `.seg` under the
        same facts (tests/stores.py's KeepingLog) overrides only this.
        """
        if fact is None:
            if not has_seg:
                raise WALCorrupted(
                    f"segment {start} is only a .col, yet no fact says it was compacted"
                )
            return "seg"
        if col is None:
            raise WALCorrupted(f"segment {start} was compacted, but its .col is missing")
        if col.physical_hash is None:
            raise WALCorrupted(f"segment {start} was compacted, but its .col is unfinished")
        if col.physical_hash != fact.physical_hash:
            raise WALCorrupted(
                f"the .col of segment {start} is not the one compacted: its hash is not the fact's"
            )
        return "col"

    def _check_header(self, header: SegmentHeader, start: int) -> None:
        if header.log_id != self._log_id:
            raise WALCorrupted(f"segment {start} belongs to another log")
        if header.start != start:
            raise WALCorrupted(f"segment {start} says it starts at {header.start}")

    def _replay(
        self, catalog: dict[int, SeriesDefined | CatalogDrop]
    ) -> Iterator[Recorded[DomainEvent]]:
        starts = self._replayed
        lineage = _Lineage(*self._generation)
        first_snapshot = self.first_snapshot()

        # The phases: the catalog below the first replayed segment; each segment's
        # records (`for number, start in enumerate(starts)`); the catalog and the
        # audit held against what was read; the forms settled (`_settle_forms`).
        def _caused(events: Sequence[Recorded[DomainEvent]]) -> None:
            """WALCorrupted for an HA leader change its record doesn't follow with its
            sample: the next event, or the one after a SeriesDefined (docs/adr/0034).

            The store writes a change just before the events of the sample that
            caused it, in that sample's record, and the audit entry of the change
            carries that sample (docs/adr/0031). Recovery's catch-up takes it from
            there, so a change without it is damage. Options were the store
            refusing it at the end of replay (but the application doesn't know
            WALCorrupted, and it doesn't see records: a change at the end of one
            record would take the first sample of the next as its cause) or the
            log, which sees each record whole (this), before the store acts on any
            of it, as TenantLog.Leaders does. For every change, not only those the audit
            lacks: a log we wrote never fails it, and damage is damage wherever.
            """
            for i, r in enumerate(events):
                if not isinstance(r.event, HALeaderChanged):
                    continue
                after = [type(e.event) for e in events[i + 1 : i + 3]]
                if after[:1] != [SampleAppended] and after != [SeriesDefined, SampleAppended]:
                    raise WALCorrupted(f"an HA leader change at LSN {r.lsn} without its sample")

        def _segment_records(start: int, *, closed: bool) -> Iterator[tuple[int, int, bytes]]:
            """A segment's records for the replay: a `.seg`'s as read, a `.col`'s expanded.

            A `.col` only holds a segment with no `.seg` (docs/adr/0040,
            "Recovery"), so it is the only copy: read strict and whole, its
            physical and chain hashes checked by `expand`, which also holds it in
            memory whole (a known cost, docs/adr/0040, "Consequences"). What it
            verified to is noted for _settle_forms.
            """
            if start not in self._cols:
                return self._files[start].recover(strict=closed, cut=False)
            records = self._col_records(self._files[start], start)
            logical = list(compacted.expand(records))
            self._found[start] = ColFound(compacted.end_hash(records[-1][2]))
            return iter(logical)

        def _predecessor() -> bytes:
            """What the PREV_HASH of segment `starts[0]`, the first one replayed, must be: the
            chain hash of the segment its own snapshot's manifest lists last, which
            the roll that began it closed (TenantLog.roll), or no hash for the
            log's first segment. WALCorrupted if the manifest names no such segment.

            Of the segment's own records, so it says nothing of the segment before
            (gone, or not read); what it adds is that a segment's header and its
            manifest agree, the anchor a local start's file checks rest on. Options
            were leaving the first segment's PREV_HASH unchecked (what every start
            did, docs/adr/0027) or this, which a log we wrote always passes.
            """
            if starts[0] == 0:
                return _NO_HASH
            last = first_snapshot.manifest[-1] if first_snapshot.manifest else None
            if last is None or last.end != starts[0]:
                raise WALCorrupted(
                    f"segment {starts[0]}'s snapshot does not list the segment before it "
                    "as its manifest's last"
                )
            return last.chain_hash

        def _agree(
            catalog: SeriesDefined | CatalogDrop, logged: SeriesDefined | SeriesDropped
        ) -> bool:
            """Whether a catalog entry says what the record at its LSN does.

            A drop by its series alone: the catalog keeps nothing else of it.
            """
            if isinstance(logged, SeriesDropped):
                return isinstance(catalog, CatalogDrop) and catalog.series_ids == logged.series_ids
            return catalog == logged

        leaders = TenantLog.Leaders(first_snapshot, lineage)
        # Leading segments may be gone (retention deleted them), or not read
        # (a local start's older ones); their series are known from the
        # catalog alone. Every entry there is held to the same rules as the
        # segments' events (lineage), in one LSN order, but only definitions
        # of series still alive are yielded (_below).
        below = sorted(lsn for lsn in catalog if lsn < starts[0])
        for lsn in below:
            match catalog[lsn]:
                case CatalogDrop(series_ids):
                    lineage.drop(lsn, series_ids)
                case definition:
                    lineage.check(Recorded(lsn, definition))
        yield from _below((lsn, catalog[lsn]) for lsn in below)

        seen: set[int] = set()
        missing: list[tuple[int, SeriesDefined | SeriesDropped]] = []
        previous = _predecessor()
        # Segment compaction: the facts, and each segment's chain hash, for
        # _settle_forms once every segment was read.
        facts: list[Recorded[SegmentCompacted]] = []
        chains: dict[int, bytes] = {}
        # docs/adr/0042, "Every deletion is a fact before its file goes": the manifest as
        # the log stood at the point being read. It starts as the oldest
        # snapshot's; each fact advances it (_advance, the live append's
        # rule); each closed segment adds its own entry, as the read found it;
        # and each later snapshot must name exactly it. So every snapshot's
        # manifest is checked against the log, as its HA section is, and what
        # is left at the end is the active segment's, advanced by the facts
        # in it: the log's manifest from here on (`manifest`). `removed`: the
        # starts a RetentionForced in the segment being read removed; those
        # of the active segment may still have their file (_check_files).
        manifest = {e.start: e for e in first_snapshot.manifest}
        removed: list[int] = []
        reader: SegmentReader | None = None  # the last segment's, once read
        for number, start in enumerate(starts):
            # Whatever refuses the log while this segment is read names it:
            # its frames, its `.col`, the lineage, the leaders, the catalog.
            with _in_segment(start):
                closed = number + 1 < len(starts)
                # Closed segments strictly: nobody writes to one after the roll,
                # so only the active segment can have been torn by a crash.
                # Invalid bytes in a closed one (a write to the wrong file, a bad
                # restore, disk damage) are corruption, and the file is left as
                # it is for whoever investigates.
                # The active one's torn tail is cut only after every check below.
                # A `.col`'s records are its segment's, expanded: through every
                # check below exactly as a `.seg`'s.
                reader = SegmentReader(_segment_records(start, closed=closed))
                if (segment_head := reader.read_head()) is None:
                    raise WALCorrupted(f"segment {start} has no complete snapshot")
                self._check_header(segment_head.header, start)
                # Like git's parent hashes: a segment glued in from a fork of
                # this log, or replaced, doesn't hash to what its successor
                # recorded. Detects; preventing two writers is a lease's job.
                # The first one read too, against its own snapshot's manifest
                # (_predecessor): its predecessor may be gone, or not read.
                if segment_head.header.prev_hash != previous:
                    raise WALCorrupted(f"segment {start} does not follow the one before it")
                if number:
                    # docs/adr/0034. Every later snapshot's HA section against
                    # the replay up to it. Not for damaged bytes: the hash chain
                    # and the frame CRCs catch those already. This catches a
                    # writer bug: a well-formed snapshot whose leaders disagree
                    # with its own log. A store restarting from it would lead
                    # differently than the live store did, and once retention
                    # deletes the segments before it, it becomes the first
                    # snapshot, the seed of the leaders, and nothing is left to
                    # contradict it. So it is caught while the log behind it
                    # still exists. Options were comparing only the newest (the
                    # one a store restarts from, but it misses an older one that
                    # retention later makes the seed) or every one (this). The
                    # cost: every snapshot is decoded at every start, not only
                    # the newest.
                    head = snapshot_codec.decode(segment_head.snapshot)
                    leaders.agree(start, head)
                    # Like the HA section, against the replay up to it: a
                    # snapshot whose manifest is not its log's would become, once
                    # retention deletes what is before it, the one a start checks
                    # the files against, with nothing left to contradict it.
                    if head.manifest != tuple(manifest.values()):
                        raise WALCorrupted(
                            f"the manifest in segment {start}'s snapshot disagrees with the log "
                            "replayed up to it"
                        )
                removed = []
                for lsn, rtype, payload in reader.rest():
                    events = list(decode_record(lsn, rtype, payload))
                    for r in events:
                        lineage.check(r)
                        leaders.check(r)
                        if isinstance(r.event, RetentionForced | SegmentCompacted):
                            if (refusal := _manifest_refusal(manifest, r.event)) is not None:
                                raise WALCorrupted(f"{refusal}, at LSN {r.lsn}")
                            _advance(manifest, r.event)
                        if isinstance(r.event, RetentionForced):
                            removed.append(r.event.start)
                        if holds(r, SegmentCompacted):
                            facts.append(r)
                        if not isinstance(r.event, SeriesDefined | SeriesDropped):
                            continue
                        seen.add(r.lsn)
                        known = catalog.get(r.lsn)
                        if known is None:
                            missing.append((r.lsn, r.event))
                        elif not _agree(known, r.event):
                            raise WALCorrupted(f"catalog and segment disagree at LSN {r.lsn}")
                    # After each event's own checks: a change that contradicts
                    # the leaders is refused for that first.
                    _caused(events)
                    self._saw(
                        start,
                        (
                            r.event.sample.timestamp
                            for r in events
                            if isinstance(r.event, SampleAppended)
                        ),
                    )
                    yield from events
                # A closed segment ends exactly where the next one starts. Less
                # means records are gone (its last ones, or a whole segment in
                # between): acknowledged data lost, so corruption. Where its
                # records end, not its file: a `.col`'s file is its own size.
                if closed and reader.end != starts[number + 1]:
                    raise WALCorrupted(
                        f"segment {start} ends at {reader.end}, not {starts[number + 1]}"
                    )
                previous = chains[start] = reader.hash.digest()
                if closed:
                    # Its entry as the roll that closed it wrote it, from what
                    # was just read: a `.seg`'s range, chain hash, newest time
                    # and size (a `.seg` holds exactly its records' bytes).
                    size = reader.end - start
                    manifest[start] = ManifestEntry(
                        start,
                        reader.end,
                        previous,
                        compacted=False,
                        physical_hash=None,
                        newest_timestamp=self._newest[start],
                        size=size,
                    )
        # The catalog is written after the WAL, so it can't hold a definition
        # or a drop the retained log doesn't. If it does, one of them was damaged.
        for lsn, entry in catalog.items():
            if lsn >= starts[0] and lsn not in seen:
                # Named by the segment that should hold it: the last that
                # starts at or before it.
                holder = max(s for s in starts if s <= lsn)
                raise WALCorrupted(f"segment {holder}: {_stray(lsn, entry)}")
        # The audit is written after the WAL, so it can't name an LSN the
        # log doesn't hold (docs/adr/0031). If it does, the WAL lost
        # acknowledged records, or the audit is another log's history.
        audit = self._opened()[1]
        if reader is None:  # pragma: no cover (`starts` holds the active segment at least)
            raise RuntimeError("no segment was replayed")
        if audit.last >= reader.end:
            raise WALCorrupted(
                f"segment {starts[-1]}: audit leads the log: an entry of LSN "
                f"{audit.last}, the log ends at {reader.end}"
            )

        # The last phase, once every segment was read: which form holds each
        # compacted segment.
        def _settle_forms() -> None:
            """Settle which form holds each segment with a `.col` or named by a fact,
            and leave the other for finish_recovery to delete; WALCorrupted, changing
            nothing on the medium, if neither may hold it.

            After the whole log was read (docs/adr/0040, "Recovery"): a
            SegmentCompacted lives in a newer segment than the one it names, so a
            segment's form can only be settled once every fact was met. Before any
            repair: a refusal here leaves the log as found.
            """
            first = next(iter(self._files))
            # A fact naming a segment twice, or with another end, was refused as
            # it was read (_manifest_refusal): each names a retained segment once.
            named: dict[int, SegmentCompacted] = {}
            # A local start's segments older than H: the fact that compacted one
            # lies in a segment it didn't read, and the manifest it trusts says
            # what that fact said (_advance: start, end, physical hash, size).
            # Those of the hot tail's facts come after, and say the same or
            # more (a compaction committed since).
            for entry in self._listed.values():
                # Compacted: its hash is there (ManifestEntry's rule), said so to the types.
                if entry.physical_hash is not None:
                    named[entry.start] = SegmentCompacted(
                        entry.start, entry.end, entry.physical_hash, entry.size
                    )
            for r in facts:
                # Its segment deleted since, by retention: history, as the
                # RetentionForced of a deleted segment is.
                if r.event.start < first:
                    continue
                named[r.event.start] = r.event
            segs = set(self._files) - self._cols
            # A `.col` alone, not read: trusted to be the one its fact names, by
            # name and form here and by size in _check_files; its records are
            # `verify`'s to check. Without a fact it is refused, as one read is.
            unread_cols = self._unread & self._cols
            # And a `.col` beside an unread `.seg` is compared with the chain hash
            # the manifest lists for it (_read_beside), not with one read.
            known_chains = {**{s: e.chain_hash for s, e in self._listed.items()}, **chains}
            # `verify` beside `ingest`: a `.col` committed after the listing, its
            # fact read by this pass (in the active segment, read last). The
            # `.seg` was read whole through the handle opened before it went;
            # the `.col` is read now, late, as one beside its `.seg` is, so the
            # fact is held to a file and not taken on its word. A start never
            # meets it (it holds the lock, nothing commits under it). Options
            # were refusing (every compaction during a pass then failed it) or
            # trusting the fact unread (the `.col` would go unchecked until the
            # next verify), or this. Gone by now too (retention, right after):
            # refused below as missing, and the caller's retry rule sees the
            # log moved.
            late: set[int] = set()
            if self._read_only:
                listed_now = set(self._medium.names())
                late = {
                    start
                    for start in named
                    if start in segs
                    and start not in self._beside
                    and start not in self._found
                    and compacted_name(start) in listed_now
                }
            for start in sorted({*named, *self._found, *self._beside, *unread_cols}):
                fact = named.get(start)
                col, file = self._found.get(start), None
                if start in unread_cols and fact is not None:
                    col = ColFound(fact.physical_hash)
                if start in self._beside or start in late:
                    col, file = _read_beside(start, fact, known_chains.get(start))
                form = self._resolve_compacted(start, has_seg=start in segs, col=col, fact=fact)
                if form == "col" and file is not None:
                    # In place: the key keeps its position among the segments.
                    seg, self._files[start] = self._files[start], file
                    seg.close()
                    self._cols.add(start)
                    # Read whole by _read_beside, so recovered: no longer unread.
                    self._unread.discard(start)
                    self._stale.append(segment_name(start))
                elif form == "seg" and file is not None:
                    file.close()
                    self._stale.append(compacted_name(start))
            self._facts, self._found, self._beside, self._listed = named, {}, set(), {}

        def _read_beside(
            start: int, fact: SegmentCompacted | None, chain: bytes | None
        ) -> tuple[ColFound, RecordFile]:
            """What a `.col` beside its `.seg` is, and its file, open.

            With no fact naming it, it goes whatever it holds, so only its header
            is read: whose it is (another log's is refused, never deleted). Not
            to its end, as a stale catalog generation isn't (_open_catalog): a
            non-strict read to the end syncs the file, for a file about to go.
            A crash before its header leaves no record of it, and it is ours.

            With a fact, it is about to be the only copy: read whole and strict,
            expanded (its physical and chain hashes checked), and its chain hash
            compared with the `.seg`'s, just read: a `.col` hashing to its fact
            but of other records is not this segment.
            """
            file = self._medium.open(compacted_name(start))
            try:
                return _what_is_beside(file, start, fact, chain), file
            except BaseException:
                # Refused: the handle goes with the refusal, not left open for
                # the process (or the test) that recovers again.
                file.close()
                raise

        def _what_is_beside(
            file: RecordFile, start: int, fact: SegmentCompacted | None, chain: bytes | None
        ) -> ColFound:
            if fact is None:
                records = file.recover(cut=False)
                head = list(itertools.islice(records, 1))
                records.close()
                if head:
                    self._check_col_header(head[0], start)
                return ColFound(None)
            whole = self._col_records(file, start)
            if not compacted.is_complete(whole):
                return ColFound(None)
            list(compacted.expand(whole))
            if compacted.read_header(whole[0]).chain_hash != chain:
                raise WALCorrupted(f"the .col of segment {start} is not the segment beside it")
            return ColFound(compacted.end_hash(whole[-1][2]))

        _settle_forms()
        # What a local start knows of the segments it didn't read: the
        # manifest it started from, H's, advanced through the hot tail and
        # held equal to A's snapshot's at A (above), so the files are
        # checked against the log's own record of them.
        self._manifest = manifest
        self._check_files(set(removed))
        self._hash, self._events_start = reader.hash, reader.events_start
        self._replayed_to = reader.end
        self._audited = starts[-1]
        # Every check of the log passed; its repairs wait for the reader's
        # (finish_recovery), which may still refuse it. The next series ID is
        # the larger of two: the header's counts IDs compacted away, which no
        # entry holds any more; the lineage's counts definitions written
        # since the header, which it doesn't.
        self._unrepaired = (missing, max(lineage.next_id, self._generation[1]))

    def finish_recovery(self) -> None:
        """Make recovery's repairs, once every recovered event was read and the
        reader refused nothing; then the log takes writes.

        The repairs: the torn tails cut (catalog, active segment, audit), a
        newest segment without a whole snapshot and the catalog's other
        generations deleted, the definitions and drops the catalog lacks
        appended. Deferred to here, out of the read, so that a log refused
        by its reader (the store, for a snapshot section that is not what its
        check writes, say: what only a replay up to the snapshot can tell)
        is left exactly as found too, as one refused by this log's own
        checks is (docs/adr/0024, docs/adr/0030). Options were making them
        at the end of the read (what this log did: a reader refusing after
        it, or reading the log a second time, found the medium changed),
        or the reader checking all it checks before the read ends (it
        can't: a snapshot section is restored only after the registry was
        replayed up to it), or this.
        """

        def _repair() -> None:
            """Append what the catalog lacks, in LSN order: runs of definitions as
            DEFINITIONS records, each drop as its own CATALOG_DROPS record."""
            entries = [
                (lsn, CatalogDrop(e.series_ids) if isinstance(e, SeriesDropped) else e)
                for lsn, e in missing
            ]
            for rtype, payload in _catalog_records(entries):
                catalog.append(rtype, payload)
            self._cataloged.update(lsn for lsn, _ in entries)
            self._drops.update(
                (lsn, e.series_ids) for lsn, e in entries if isinstance(e, CatalogDrop)
            )

        if self._unrepaired is None:
            raise RuntimeError("read every recovered event before finishing recovery")
        missing, next_series_id = self._unrepaired
        self._unrepaired = None
        # Now the torn tails go, before anything is appended after them (the
        # catalog repair below, the next batch).
        catalog, audit = self._opened()
        catalog.cut_tail()
        self._active.cut_tail()
        audit.finish(self._log_id)
        if self._dropped is not None:
            self._medium.delete(segment_name(self._dropped))
            self._dropped = None
        # The catalog's other generations, a partial newer one and a stale
        # older one, go with the torn tails: like them, a repair, so only
        # once nothing can refuse the log any more. So does the form of a
        # segment that doesn't hold it (_settle_forms): a `.seg` whose `.col`
        # was committed, a `.col` that never was.
        for name in self._stale:
            self._medium.delete(name)
        self._stale = []
        # Repaired only now, every check passed: options were per record as
        # met (a refusal later in the pass would leave a catalog changed
        # by a log it then refused, perhaps with a foreign segment's
        # definitions) or this. The catalog stays in LSN order either way:
        # what it lacks is always the newest definitions and drops (WAL
        # first, then catalog), and a crash in the middle of the repair
        # leaves a catalog the next recovery continues from.
        _repair()
        self._next_series_id = next_series_id
        self._recovered = True

    def replay(self, start: int) -> Generator[Recorded[DomainEvent]]:
        """What a store replays when it starts at segment `start`: the catalog's
        definitions of the series alive below it, in LSN order (_below), then
        every event from it on. ValueError for a `start` inside the retained
        log that no segment begins at.

        The store's replay after recover (from `replay_starts()[0]`), and a
        projection's warm-up live (from `hot_tail_start()`, see
        TimeSeriesStore.subscribe), so the two see the same events. A start
        below the oldest retained segment replays the whole retained log,
        from the catalog below that segment.

        The log's only read of its events after recover: `replay(0)` is the
        whole retained log. Options were also keeping a read from any LSN
        (`read(start)`, which only tests and tools called: a second path to
        keep in step with this one) or this.
        """
        begin = max(start, next(iter(self._files)))
        if begin not in self._files:
            raise ValueError(f"no segment starts at {start}")
        entries = [(lsn, e) for lsn, e in self.catalog_entries() if lsn < begin]
        yield from _below(entries)
        for segment in [s for s in self._files if s >= begin]:
            yield from _decode_all(self._logical(segment))

    def _logical(self, start: int) -> Iterator[tuple[int, int, bytes]]:
        """Segment `start`'s records, whichever form holds it: a `.col`'s
        expanded (compacted.expand)."""
        file = self._file(start)
        if start not in self._cols:
            return file.read(start)
        return compacted.expand(file.read())

    def _file(self, start: int) -> RecordFile:
        """Segment `start`'s file, recovered: strictly, the first time a segment a
        local start skipped is read (see `_unread`), so its frames, CRCs and
        header are checked then, and damage there is WALCorrupted to that
        reader. Not its physical hash or its chain: those are `verify`'s."""

        def _recover_unread() -> None:
            """Recover a segment a local start skipped, strictly, and check its header."""
            records = file.recover(strict=True)
            first = next(records, None)
            for _ in records:
                pass
            # And its header: what a local start trusted by name alone is this
            # log's segment `start`. Options were frames and CRCs only (a
            # `.col` of another log, or of another start, read through its
            # index by `read_series` was served without a word), the whole
            # check a replay makes (the physical hash of a `.col`, the chain
            # to its neighbours: a full read of the segment, its neighbours'
            # too, which is `verify`'s, on the reader's thread) or this: the
            # header, in a record the strict read decodes anyway. A `.col`
            # whose blocks don't hash to its fact, or a segment that breaks
            # the chain, is still served until `verify` reads it.
            # Not empty: its size is the manifest's (_check_files), never 0
            # for a closed segment, and a strict read refuses bytes that hold
            # no whole record. Unless the file changed since: damage, refused.
            if first is None:
                raise WALCorrupted("no record where the manifest has a segment")
            if start in self._cols:
                self._check_col_header(first, start)
            else:
                self._check_header(decode_segment_header(*first[1:]), start)
            self._unread.discard(start)

        file = self._files[start]
        if start in self._unread:
            with _in_segment(start):
                _recover_unread()
        return file

    def read_series(
        self, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """(series_id, timestamp, value) of every sample of `series_ids` in the
        retained segments with `start_ts <= timestamp < end_ts` (empty when
        `start_ts >= end_ts`): segments oldest first; within a segment by
        series id ascending, a series' samples in log order. The read API of
        docs/adr/0040, whatever form each segment is in.

        A `.col` is read through its index (compacted.read_tail): only the
        blocks of these series whose time range overlaps the read's are read
        and decoded. A `.seg` is scanned, every record decoded: it has no
        index, and the ones that stay `.seg` are the hot tail (two segments)
        and a backlog the builder hasn't reached.

        Why this order, and not time order across series or log order within
        a segment: it is the `.col`'s own (blocks are stored series
        ascending), so a `.col` is read in one pass over its index, and a
        `.seg` is put into it by a stable sort of the samples it holds (a
        segment's worth of memory, which a `.seg` read holds anyway to sort).
        One order for both forms is what makes a segment read the same
        whichever form it is in. A caller that wants time order across
        series sorts; within a series, log order is time order already (the
        registry refuses a sample older than its series' newest, OutOfOrderSample).

        A plain read of what the log holds, with no clock: samples past the
        TTL that retention hasn't deleted yet are returned (the store bounds
        its read by its clock; see TimeSeriesStore.read_series). Dropped
        series too: the log has no registry, the store asks only for live
        ones. Lazy, segment by segment: a caller reading one series over a
        day never holds more than a segment of it. So not to be held across a
        write: a roll's retention may delete a segment it has yet to reach
        (KeyError); TimeSeriesStore.read_series returns a list for that reason.
        """
        for start in list(self._files):
            yield from self.segment_series(start, series_ids, start_ts, end_ts)

    def segment_series(
        self, start: int, series_ids: Collection[int], start_ts: int, end_ts: int
    ) -> Iterator[tuple[int, int, float]]:
        """`read_series` of one retained segment, `start`: (series_id, timestamp,
        value) by series id, each series in log order; empty when the segment
        is skipped by its newest time, or the range or the IDs are empty.

        For a reader that picks which segments to read (query/application/chart.py's
        adapter: the hot tail it already decoded is not read again, and a
        segment a snapshot says the series is past is not read at all).
        """
        wanted = frozenset(series_ids)
        if not wanted or start_ts >= end_ts:
            return
        # A segment whose newest sample is older than the range, or that
        # has none, is skipped unread, whatever its form: `_newest` is
        # kept for retention anyway, and for a `.col` it is its index's
        # max_ts (see segments()), so this is the index's segment range
        # without reading the index. Only the upper end: a segment's
        # oldest sample time is kept nowhere, and a segment after the
        # range is found by its index (a `.col`, no block decoded) or
        # scanned (a `.seg`). Options were keeping each segment's oldest
        # time too (one more int per segment, kept by append and by
        # recovery, for the hot tail's two scans) or this.
        newest = self._newest[start]
        if newest is None or newest < start_ts:
            return
        if start in self._cols:
            file = self._file(start)
            index = compacted.read_tail(file.read, file.end)
            yield from compacted.select(index.blocks, file.read, wanted, start_ts, end_ts)
            return
        found: dict[int, list[tuple[int, float]]] = {}
        for r in _decode_all(self._logical(start)):
            event = r.event
            if isinstance(event, SampleAppended) and event.series_id in wanted:
                t = event.sample.timestamp
                if start_ts <= t < end_ts:
                    found.setdefault(event.series_id, []).append((t, event.sample.value))
        for series_id in sorted(found):
            for t, value in found[series_id]:
                yield series_id, t, value

    def close(self) -> None:
        for file in self._files.values():
            file.close()
        if self._compaction is not None:
            self._compaction.file.close()
        if self._catalog is not None:
            self._catalog.close()
        if self._audit is not None:
            self._audit.close()


class _Lineage:
    """Which series exist at each point of the log, to refuse one that contradicts itself.

    docs/adr/0030. Fed every event recovery yields, in LSN order, the
    catalog's below the first segment included. A log we wrote never fails
    these; one that does was damaged or mixed with another, and the store
    must not start on it:
      - a series ID below one already handed out (IDs are never reused),
        or, after the catalog generation's start, below the next ID its
        header gives (the IDs compacted away count too);
      - a definition repeating the labels of a series not dropped before it;
      - a sample of a series dropped before it, or never defined;
      - a drop of a series never defined, or of one dropped already.

    Why here and not in the registry, which raises for most of these too:
    the registry's errors reach the caller as what they are (UnknownSeries,
    DuplicateSeries), right for code that passes a bad event, while this
    knows the events came from a medium and reports WALCorrupted, before
    the store has acted on any of them. Options were translating the
    registry's errors in the store (the application would have to know the
    infrastructure's error) or in the composition root (it would also catch
    a bug elsewhere and call it corruption). The cost: a set lookup per
    replayed event, and an ID and labels per live series while recovery
    runs, freed after it.
    """

    def __init__(self, generation: int = 0, floor: int = 0) -> None:
        self._alive: dict[SeriesId, Labels] = {}
        self._by_labels: dict[Labels, SeriesId] = {}
        self._dropped: set[SeriesId] = set()
        self._next_id = 0
        # The current catalog generation's LSN and the next ID its header
        # gives: every series defined at or after that LSN has an ID at
        # least that (docs/adr/0030).
        self._generation, self._floor = generation, floor

    def check(self, entry: Recorded[DomainEvent]) -> None:
        match entry.event:
            case SeriesDefined(series_id, labels):
                if series_id < self._next_id:
                    raise WALCorrupted(
                        f"series {series_id} defined again at LSN {entry.lsn}: "
                        "its ID was handed out before"
                    )
                if entry.lsn >= self._generation and series_id < self._floor:
                    raise WALCorrupted(
                        f"series {series_id} defined at LSN {entry.lsn}, after catalog "
                        f"generation {self._generation}: below {self._floor}, the next ID it gives"
                    )
                if (other := self._by_labels.get(labels)) is not None:
                    raise WALCorrupted(
                        f"series {series_id} at LSN {entry.lsn} repeats the labels of "
                        f"series {other}, not dropped"
                    )
                self._alive[series_id] = labels
                self._by_labels[labels] = series_id
                self._next_id = series_id + 1
            case SampleAppended(series_id, _):
                if series_id not in self._alive:
                    raise WALCorrupted(
                        f"sample of series {series_id}, dropped or never defined, "
                        f"at LSN {entry.lsn}"
                    )
            case SeriesDropped(series_ids):
                self.drop(entry.lsn, series_ids)
            case _:
                pass  # deliveries, configs, forced retention, HA facts: no series' life

    def drop(self, lsn: int, series_ids: Sequence[SeriesId]) -> None:
        """A drop at `lsn`: a record's, or a catalog entry's whose record is gone."""
        for series_id in series_ids:
            if series_id in self._dropped:
                raise WALCorrupted(f"series {series_id} dropped twice, at LSN {lsn}")
            if series_id not in self._alive:
                raise WALCorrupted(f"drop of series {series_id}, never defined, at LSN {lsn}")
        for series_id in series_ids:
            del self._by_labels[self._alive.pop(series_id)]
            self._dropped.add(series_id)

    @property
    def next_id(self) -> int:
        """One above every ID met, dropped or not: what no new series may get below."""
        return self._next_id

    def labels(self, series_id: SeriesId) -> Labels:
        """The labels of a series alive at this point of the log."""
        return self._alive[series_id]


@contextlib.contextmanager
def _in_segment(start: int) -> Iterator[None]:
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


def _manifest_refusal(
    manifest: dict[int, ManifestEntry], fact: RetentionForced | SegmentCompacted
) -> str | None:
    """Why `fact` can't follow `manifest`, or None if it can (docs/adr/0042,
    "Every deletion is a fact before its file goes").

    A RetentionForced names exactly the oldest entry: retention deletes
    oldest first, one segment per fact, so anything else names a segment
    that isn't next or a range that isn't one. A SegmentCompacted names a
    listed `.seg` by its exact range. One rule for the live append, which
    refuses with a ValueError before writing, and for recovery, which
    refuses the log with WALCorrupted: a fact the log accepts live is one
    it accepts on every start.
    """
    if isinstance(fact, RetentionForced):
        oldest = next(iter(manifest.values()), None)
        if oldest is None or (oldest.start, oldest.end) != (fact.start, fact.end):
            held = "none" if oldest is None else f"[{oldest.start}, {oldest.end})"
            return (
                f"RetentionForced of [{fact.start}, {fact.end}) does not name the oldest "
                f"closed segment in the manifest ({held})"
            )
        return None
    entry = manifest.get(fact.start)
    if entry is None:
        return f"SegmentCompacted of segment {fact.start}: no closed segment in the manifest"
    if entry.compacted:
        return f"segment {fact.start} is compacted already: a SegmentCompacted names it twice"
    if entry.end != fact.end:
        return f"segment {fact.start} ends at {entry.end}, yet its SegmentCompacted says {fact.end}"
    return None


def _advance(manifest: dict[int, ManifestEntry], fact: RetentionForced | SegmentCompacted) -> None:
    """Apply a fact `_manifest_refusal` accepted: a RetentionForced removes its
    entry, a SegmentCompacted turns its entry into the `.col` it names."""
    if isinstance(fact, RetentionForced):
        del manifest[fact.start]
        return
    manifest[fact.start] = replace(
        manifest[fact.start], compacted=True, physical_hash=fact.physical_hash, size=fact.size
    )


def _stray(lsn: int, entry: SeriesDefined | CatalogDrop) -> WALCorrupted:
    """A catalog entry no retained segment holds, though it should."""
    kind = "a drop" if isinstance(entry, CatalogDrop) else "definitions"
    return WALCorrupted(f"catalog holds {kind} the log doesn't (LSN {lsn})")


def read_generation(
    lsn: int, records: Sequence[tuple[int, int, bytes]]
) -> tuple[CatalogHeader, dict[int, SeriesDefined | CatalogDrop]]:
    """A complete generation's header and entries, checked (docs/adr/0030):
    `records` read whole from its header on, its CATALOG_END among them.

    Public for a reader beside the log (series_follower.py), so a generation
    is decoded and checked by one function whoever reads it.

    Its end must count and hash the base records exactly, and its header's
    next ID must be above every ID the base holds. Only the base: entries
    appended later are of series defined after the header was written, so
    above its next ID by construction (which _Lineage checks against the log).
    """
    header = decode_catalog_header(*records[0][1:])
    end = next(i for i, r in enumerate(records) if i and r[1] == RecordType.CATALOG_END)
    base = records[1:end]
    count, digest = decode_catalog_end(*records[end][1:])
    if count != len(base):
        raise WALCorrupted(
            f"catalog generation {lsn}: its end counts {count} records, not {len(base)}"
        )
    hasher = hashlib.sha256()
    for record in base:
        hash_record(hasher, *record)
    if hasher.digest() != digest:
        raise WALCorrupted(f"catalog generation {lsn} does not hash to its end")
    catalog: dict[int, SeriesDefined | CatalogDrop] = {}
    highest = -1
    for index, (_, rtype, payload) in enumerate(records):
        if index in (0, end):
            continue
        for entry_lsn, entry in catalog_record_entries(rtype, payload):
            if entry_lsn in catalog:
                raise WALCorrupted(f"catalog defines LSN {entry_lsn} twice")
            catalog[entry_lsn] = entry
            if index < end and isinstance(entry, SeriesDefined):
                highest = max(highest, entry.series_id)
    if header.next_series_id <= highest:
        raise WALCorrupted(
            f"catalog generation {lsn} gives next series ID {header.next_series_id}, "
            f"yet holds series {highest}"
        )
    return header, catalog


def _generation_entries(
    records: Iterable[tuple[int, int, bytes]],
) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
    """A generation's entries, base and appended, in LSN order; its header and end skipped."""
    _, *rest = records
    return sorted(
        (
            (lsn, entry)
            for _, rtype, payload in rest
            if rtype != RecordType.CATALOG_END
            for lsn, entry in catalog_record_entries(rtype, payload)
        ),
        key=lambda e: e[0],
    )


def _catalog_records(
    entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
) -> Iterator[tuple[int, bytes]]:
    """(type, payload) of the catalog records for entries in LSN order: runs of
    definitions as DEFINITIONS records, each drop as its own CATALOG_DROPS."""
    run: list[tuple[int, bytes]] = []
    for lsn, entry in entries:
        if isinstance(entry, SeriesDefined):
            run.append((lsn, encode_definition(entry.series_id, entry.labels)))
            continue
        yield from ((RecordType.DEFINITIONS, p) for p in _definition_payloads(run))
        run = []
        yield RecordType.CATALOG_DROPS, encode_catalog_drops(lsn, entry.series_ids)
    yield from ((RecordType.DEFINITIONS, p) for p in _definition_payloads(run))


def _definition_payloads(entries: Iterable[tuple[int, bytes]]) -> Iterator[bytes]:
    """DEFINITIONS payloads for (LSN, encoded definition) entries: as few as fit.

    One record for one WAL record's definitions, as a rule; more only when
    they don't fit, since a catalog entry is 7 bytes longer than the WAL's
    (an LSN in place of an entry type). None for no entries.
    """
    chunk: list[bytes] = []
    size = 0
    for lsn, definition in entries:
        entry = _LSN.pack(lsn) + definition
        # `chunk` non-empty: never an empty record, which the decoder
        # refuses (encode guarantees any single entry fits).
        if chunk and size + len(entry) > MAX_PAYLOAD_SIZE:
            yield b"".join(chunk)
            chunk, size = [], 0
        chunk.append(entry)
        size += len(entry)
    if chunk:
        yield b"".join(chunk)


def _below(
    entries: Iterable[tuple[int, SeriesDefined | CatalogDrop]],
) -> Iterator[Recorded[SeriesDefined]]:
    """What the catalog's entries below the first segment replay as, in LSN order:
    the definitions of series not dropped there, and nothing else.

    A drop below the first segment had its record in a deleted segment, and
    the series' definition came before it, so it was deleted too: at the
    first retained LSN the series doesn't exist. Nobody hears of it, the
    registry, the checks and the projections alike, which is the truth of
    the log from there on. Its record aged out with its segment, as a
    RetentionForced does (docs/adr/0029); the audit log keeps it past the
    TTL, with the series' labels (docs/adr/0031). The catalog keeps the definition
    and the entry to keep the series dropped and for recovery to check
    (_Lineage), until the catalog is rewritten without them; and the IDs
    still count (TenantLog.next_series_id), so none is handed out again.

    Options were replaying the entry as a SeriesDropped (the entry has no
    reason, note or time, so stand-ins: a made-up fact an audit projection
    would take as true), widening the entry with them (a second copy of the
    record, there only to be replayed to someone who never heard of the
    series), handing it to checks and the registry but not to plain
    projections (two views of one log), or this.
    """
    entries = list(entries)
    gone = {
        series_id
        for _, entry in entries
        if isinstance(entry, CatalogDrop)
        for series_id in entry.series_ids
    }
    for lsn, entry in entries:
        if isinstance(entry, SeriesDefined) and entry.series_id not in gone:
            yield Recorded(lsn, entry)


def _decode_all(records: Iterable[tuple[int, int, bytes]]) -> Iterator[Recorded[DomainEvent]]:
    """The events of a segment's records; its header and snapshot are no events."""
    for lsn, rtype, payload in records:
        if rtype not in FRAMING:
            yield from decode_record(lsn, rtype, payload)


def catalog_record_entries(
    rtype: int, payload: bytes
) -> list[tuple[int, SeriesDefined | CatalogDrop]]:
    """The (LSN, event) entries of one catalog record, definitions or a drop;
    WALCorrupted for a record of another type or one that doesn't decode.
    Public for a reader that follows the catalog by offset (series_follower.py)."""
    if rtype == RecordType.CATALOG_DROPS:
        lsn, series_ids = decode_catalog_drops(rtype, payload)
        return [(lsn, CatalogDrop(series_ids))]
    return list(decode_catalog(rtype, payload))


def encode_catalog_drops(lsn: int, series_ids: Sequence[SeriesId]) -> bytes:
    """A CATALOG_DROPS payload: the drop at `lsn` named these series."""
    return _DROPS.pack(lsn, len(series_ids)) + b"".join(_SERIES_ID.pack(i) for i in series_ids)


def decode_catalog_drops(rtype: int, payload: bytes) -> tuple[int, tuple[SeriesId, ...]]:
    """(DROP_LSN, series IDs) of a catalog drop entry; WALCorrupted for anything
    `encode_catalog_drops` doesn't write from a SeriesDropped."""
    if rtype != RecordType.CATALOG_DROPS:
        raise WALCorrupted(f"unknown catalog record type {rtype}")
    if len(payload) < _DROPS.size:
        raise WALCorrupted("truncated catalog drop")
    lsn, count = _DROPS.unpack_from(payload)
    # Checked against the bytes there before anything is built, so a corrupt
    # count of 4 billion allocates nothing.
    if len(payload) - _DROPS.size != count * _SERIES_ID.size:
        raise WALCorrupted("catalog drop of the wrong length for its count")
    series_ids = tuple(
        SeriesId(_SERIES_ID.unpack_from(payload, _DROPS.size + i * _SERIES_ID.size)[0])
        for i in range(count)
    )
    # What a SeriesDropped holds: at least one, ascending, unique.
    if not series_ids or list(series_ids) != sorted(set(series_ids)):
        raise WALCorrupted("catalog drop of no series, or not ascending and unique")
    return lsn, series_ids


def encode_catalog(entries: Iterable[tuple[int, SeriesDefined]]) -> bytes:
    """A DEFINITIONS payload, (WAL LSN, definition) per entry: tests and fuzz only."""
    return b"".join(_LSN.pack(lsn) + encode_definition(d.series_id, d.labels) for lsn, d in entries)


def decode_catalog(rtype: int, payload: bytes) -> list[tuple[int, SeriesDefined]]:
    """The (WAL LSN, definition) entries of one catalog record."""
    if rtype != RecordType.DEFINITIONS:
        raise WALCorrupted(f"unknown catalog record type {rtype}")
    if not payload:
        raise WALCorrupted("empty catalog record")
    pos, out = 0, []
    while pos < len(payload):
        if pos + _LSN.size > len(payload):
            raise WALCorrupted("truncated catalog entry")
        (lsn,) = _LSN.unpack_from(payload, pos)
        definition, pos = decode_definition(payload, pos + _LSN.size)
        out.append((lsn, definition))
    return out
