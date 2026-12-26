# Formats: the log's files and their bytes

The formats every process reads the log through. They are contracts (ADR
[0036](../../../docs/adr/0036-target-language-rust.md)): a new version lands
in Python first, an unknown one is refused, and no reader of an older one is
kept while nothing is deployed (ADR
[0042](../../../docs/adr/0042-local-recovery.md)). The byte layouts are
written out in each module's docstring and comments, next to the code that
reads and writes them; this page says where each one is. The segment and
the catalog carry no version in their headers. At start, an older data
directory is refused by the audit's `AUDIT_FORMAT_VERSION`, read before any
snapshot, and the hot tail's snapshots by their `_VERSION`. An older
segment's snapshot, which comes right after its header, is refused by
`_VERSION` when it is first read, or by `gregoreo verify`.

| File | What it holds | Module | Version | Decided in |
|---|---|---|---|---|
| any record file | records: a header (length, CRC) and a payload of at most 64 KiB, synced one by one; a torn tail is cut at recovery | `facts/infrastructure/wal.py` | none: the record frame is fixed | ADR [0003](../../../docs/adr/0003-sync-every-record-and-torn-tail-recovery.md), [0013](../../../docs/adr/0013-group-commit-one-record-per-batch.md) |
| `wal/<start>.seg` | a segment: its header, its snapshot, then the facts as EVENTS records | `facts/infrastructure/event_log.py`, `facts/infrastructure/wire.py`, `facts/infrastructure/decision_codec.py`, `facts/infrastructure/check_fact_codec.py` | none in its header | ADR [0025](../../../docs/adr/0025-segments-and-series-catalog.md), [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md) |
| the snapshot at a segment's start | the state a start needs, cut into payloads | `facts/infrastructure/snapshot_codec.py` | `_VERSION` | ADR [0027](../../../docs/adr/0027-snapshot-at-the-start-of-each-segment.md) |
| `wal/<start>.col` | a closed segment compacted to columns, expanded back byte for byte | `facts/infrastructure/compacted.py`, `facts/infrastructure/column_codec.py` | `FORMAT_VERSION` | ADR [0040](../../../docs/adr/0040-compacted-segments.md) |
| `series.<lsn>.catalog` | the series catalog | `facts/infrastructure/catalog.py` | none in its header | ADR [0025](../../../docs/adr/0025-segments-and-series-catalog.md) |
| `audit.log` | every domain fact but raw data, kept past retention | `facts/infrastructure/audit_log.py`, `facts/infrastructure/audit_codec.py`, `facts/infrastructure/audit_scanner.py`, `facts/infrastructure/phase_entry_codec.py` | `AUDIT_FORMAT_VERSION` | ADR [0031](../../../docs/adr/0031-audit-log.md) |

How the files are read and written:

- `facts/infrastructure/medium.py` is the port (`Medium`, `RecordFile`), with a
  memory medium for tests; `facts/infrastructure/disk_medium.py` is the same port
  over one data directory (ADR [0023](../../../docs/adr/0023-core-first-over-a-storage-medium.md),
  [0039](../../../docs/adr/0039-the-disk-medium.md)).
- `facts/infrastructure/log_reader.py` (`LogReader`) is the log's one reading of
  those files: segments, catalog and audit, a local start or a full read;
  `facts/infrastructure/open_log.py` (`OpenLog`) opens them for it, and
  `facts/infrastructure/files_check.py` (`FilesCheck`) holds them, once read, to
  what the log says of them.
  `ingest/infrastructure/log_writer.py` (`LogWriter`), in `ingest` alone, writes
  them, over that reader: a `.col` through
  `ingest/infrastructure/compaction.py` (`Compaction`), the catalog through
  `ingest/infrastructure/catalog_writer.py` (`CatalogWriter`). `facts/infrastructure/segments.py` names a segment's file, reads its
  records in order and holds the segments a log retains (`RetainedSegments`), and `facts/infrastructure/log_checks.py` holds the rules
  the log obeys as it is read.
  `facts/infrastructure/layout_read.py` reads the log's layout as a start does.
- `facts/infrastructure/audit_follower.py` follows `audit.log` from a process that
  never writes it, and `facts/infrastructure/second_look.py` judges what a
  follower's failed poll means (ADR [0045](../../../docs/adr/0045-query-process-and-explain.md)).

One more contract is not a file: the frames a client and `ingest` exchange over
the port. Their bytes are in [port.md](port.md), their module is
`facts/infrastructure/port_codec.py`, and the version is a byte of the
connection's opening.

Surprising behaviour of these formats is in [gotchas.md](gotchas.md).

## The DELIVERED record

Record type 28 in a segment, and the body of the audit's kind 6, byte for byte the same
(ADR [0082](../../../docs/adr/0082-delivered-names-its-notifications.md)). Little endian. A
`str` is a `u16` length and that many bytes of UTF-8. Type 4 was a delivery round with a
position; it is retired and refused as unknown.

| Field | Type | Meaning |
|---|---|---|
| COUNT | `u32` | how many deliveries follow |

Then each delivery:

| Field | Type | Meaning |
|---|---|---|
| ABOUT | `u8` | 0: an alert; 1: a removed check's closing |
| LAST | `u8` | 1; 0 on a leading part of a delivery cut by its receipts |
| STATE | `u8` | the state told: 0 OK, 2 FIRING. A closing's is OK |
| LSN | `u64` | the fact that decided the notification; 2^63 or more is refused |
| AT | `i64` | when it went out, ms since the epoch, wall clock |
| CHECK | `str` | |
| VERSION | `str` | |
| GROUP | labels | only with ABOUT 0 |
| RECEIPT_COUNT | `u16` | 0: told to nobody |

Then each receipt: RECIPIENT, CHANNEL, TARGET and REFERENCE, each a `str` of at most 1,024
bytes.

A `Delivered` over one record is written as several, each of whole deliveries. One delivery
over a record is cut into parts that repeat everything up to GROUP. Only the final part has
LAST 1, and only that part delivers the notification. One whose fields up to GROUP leave no
room for its largest receipt is not written: `TooLargeForTheLog`.

## The CHECK_DEFINED record

Record type 29 in a segment, and the body of the audit's kind 14, byte for byte the same
(ADR [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md)). Little endian.

| Field | Type | Meaning |
|---|---|---|
| SIGNATURE | `u8` | what caused the fact: 0, `reported`, the only one |
| AT | `i64` | when it was written, ms since the epoch, wall clock |
| LENGTH | `u16` | how many bytes of definition follow, at most 16,384 |
| DEFINITION | bytes | the check's canonical definition, to the payload's end |

The check's name and version are not stored: they are read from the definition, the version
as the first 16 hexadecimal digits of its SHA-256. A payload is refused if its signature is
another, if its length is not what follows, or if the bytes are no stored definition. Of the
`semantics` implemented, that is what `check_of` accepts. Of another whole number from 1, it is
canonical JSON within the same limits of size and nesting: an object with that `semantics` and
a `name` of 1 to 255 bytes.

## What is owed, in a snapshot

Since version 7 the snapshot begins with its LSN (`i64`) alone; up to 6 a delivery position
followed it. Its section of what is owed is a `u32` count and as many notifications, whole, in
the order they are sent in: by LSN, at one LSN closings first, then by identity and group. Each
is there once, and each was decided at an LSN of 0 or more, before the snapshot's. Any other section is refused.

## The definitions in force, in a snapshot

The last section of version 8 (ADR [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md)).
Little endian: COUNT `u32`, then for each definition, ascending by identity:

| Field | Type | Meaning |
|---|---|---|
| LSN | `u64` | of its CHECK_DEFINED record, below the snapshot's |
| LENGTH | `u32` | how many bytes of payload follow |
| PAYLOAD | bytes | the payload of that record, byte for byte |

Each identity is there once, each at an LSN of its own, and only one the snapshot's config
lists. An identity it lists must be there if the snapshot has a section with that check's state.
One without such a section may be missing: a deciding projection that is no `Check` has neither.
A section that breaks one of these rules is refused by the writer, and by the reader whatever
its CRC says.

A section that keeps these rules can still say something else than the log, if a writer with a
fault wrote it. So each reading of the log compares it, and the config beside it, with the facts
from the first snapshot it reads. That first one has nothing before it, and is taken at its
word: for `verify` it is the oldest one retained, for a start that of the newest closed segment.
