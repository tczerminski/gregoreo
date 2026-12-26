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
| DEFINITION | bytes | the stored definition (below), to the payload's end |

The check's name and version are not stored: they are read from the definition, the version
as the first 16 hexadecimal digits, in lower case, of its SHA-256. A payload is refused if its
signature is another, if its length is not what follows, or if the bytes are no stored definition.

### The stored definition

One JSON object in its canonical bytes, by the rules of the check language, Section
[7.4](check-language.md#74-canonical-bytes): keys sorted, no spaces, ASCII, one spelling for each
number. It is checked in the order of Section
[7.5](check-language.md#75-validation-in-two-places), whose "What is implemented" says where the
check differs from that document. At most 16,384 bytes, nested at most 32 deep.

Section 7.1 has the definition with an expression tree, which is planned. Under `semantics` 1 the
stored one has a `matcher` in the place of `input` and `direction`, and these keys, no other:

| Key | Type | Required | Value |
|---|---|---|---|
| `debounce` | object or null | yes | the wait before firing: `null`, `{"samples": n}` with n from 1 to 4,294,967,295, or `{"ms": d}` with d from 1 to 9,223,372,036,854,775,807 |
| `independent_by` | list of strings | no | 1 to 8 label names, each 1 to 255 bytes of UTF-8, ascending by code points, none twice; left out when there is none, never empty |
| `matcher` | object | yes | label names to values, all strings; none, and an empty name or value, are accepted |
| `max_gap` | integer or null | yes | ms, from 1 to 9,223,372,036,854,775,807 |
| `name` | string | yes | 1 to 255 bytes of UTF-8 |
| `resolve_debounce` | object or null | yes | the wait before resolving, as `debounce` |
| `semantics` | integer | yes | `1` |
| `threshold` | float | yes | finite, written as a float (`90.0`, never `90`), never `-0.0`; the check is above it when a sample is greater |
| `type` | string | yes | `"threshold"` |

The smallest check, in 145 bytes. Their SHA-256 begins with `e1b2d5cd41b197ca`, so its identity
is `up@e1b2d5cd41b197ca`:

```text
{"debounce":null,"matcher":{"__name__":"up"},"max_gap":null,"name":"up","resolve_debounce":null,"semantics":1,"threshold":0.5,"type":"threshold"}
```

A log may hold definitions of a `semantics` the reader does not implement. Of any other whole
number from 1, a stored definition is an object with that `semantics` and a `name` of 1 to 255
bytes, in the same spelling and within the same limits of size and nesting. Its other keys may be
anything. Booleans (`true`, `false`) and `-0.0` may be there, and stay as they are written; a
number that no float can hold is refused. Such a definition is shown and never run.

## The CHECK_REMOVED record

Record type 30 in a segment (ADR
[0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). Little
endian.

| Field | Type | Meaning |
|---|---|---|
| SIGNATURE | `u8` | what caused the fact: 0, `reported`, the only one |
| DEFINED | `u64` | the role `defined`: how many bytes before this record the CHECK_DEFINED record it ends begins, from 1 |
| AT | `i64` | when it was written, ms since the epoch, wall clock |
| CHECK | `str` | the check's name |
| VERSION | `str` | its version |

A `str` is its length as a `u16` and its UTF-8 bytes. The removal of `up@e1b2d5cd41b197ca`,
defined 300 bytes earlier, at 1765000000000, is 39 bytes:

```text
00                                        SIGNATURE 0
2c 01 00 00 00 00 00 00                   DEFINED 300
00 b2 32 f2 9a 01 00 00                   AT 1765000000000
02 00 75 70                               CHECK "up"
10 00 65 31 62 32 64 35 63 64 34 31 62 31 39 37 63 61
                                          VERSION "e1b2d5cd41b197ca"
```

With the 17 bytes of its header, the record is 56. A reader has the reference as an LSN: the
record's own minus DEFINED.

What a payload is refused for: another signature, a DEFINED of 0 or one that reaches past LSN 0,
a string that is no UTF-8, and a byte too few or too many. No log ever held anything before LSN 0,
so that is damage and never "beyond retention".

What a read of the log checks of the reference (`CitedDefinitions`, `log_checks.py`):

| The cited LSN | What happens |
|---|---|
| in a segment that was read | a CHECK_DEFINED of that name and version must begin there, or the log is refused as corrupted |
| below the first segment read, a full read (`verify`) | beyond retention: accepted, and `verify` says so |
| below the first segment read, a start | accepted: `verify` checks it |

Whether that definition was still in force is `DefinedChecks`' to refuse, in `ingest`.

## A removed check, in the audit

The body of the audit's kind 1 since format 4, 30 bytes for the check above. Little endian.

| Field | Type | Meaning |
|---|---|---|
| AT | `i64` | when the fact behind the entry was written, ms since the epoch, wall clock |
| CHECK | `str` | |
| VERSION | `str` | |

Two facts have this entry, each at its own LSN and with its own AT: a `CheckRemoved`, and a
`CheckDefined` that gives a name another version, for the version it ends. It is never the time the entry
was written: a start writes the entries a crash kept back, and they must be the same bytes. The
definition a removal cites is not in the entry.

## What is owed, in a snapshot

Since version 7 the snapshot begins with its LSN (`i64`) alone; up to 6 a delivery position
followed it. Its section of what is owed is a `u32` count and as many notifications, whole, in
the order they are sent in: by LSN, at one LSN closings first, then by identity and group. Each
is there once, and each was decided at an LSN of 0 or more, before the snapshot's. Any other section is refused.

## The definitions in force, in a snapshot

The last section of version 9 (ADR [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md),
[0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). It alone says
which checks run at the snapshot's LSN.
Little endian: COUNT `u32`, then for each definition, ascending by the UTF-8 bytes of the check's
name (so `a` comes before `a-b`):

| Field | Type | Meaning |
|---|---|---|
| LSN | `u64` | of its CHECK_DEFINED record, below the snapshot's |
| LENGTH | `u32` | how many bytes of payload follow |
| PAYLOAD | bytes | the payload of that record, byte for byte |

Each name is there once, and each definition has an LSN of its own. The definition of `up` above,
from a CHECK_DEFINED record at LSN 300 written at 1765000000000, is the whole section of a shard
with that one check, in 172 bytes:

```text
01 00 00 00                               COUNT 1
2c 01 00 00 00 00 00 00                   LSN 300
9c 00 00 00                               LENGTH 156
00                                        SIGNATURE 0
00 b2 32 f2 9a 01 00 00                   AT 1765000000000
91 00                                     LENGTH 145
7b 22 64 65 62 6f 75 6e ... 22 7d         DEFINITION {"debounce":null, ... "type":"threshold"}
```

A section with a check's state is there only for an identity in force. The other way round none is
asked for: a check quarantined, or one that has just been defined, may have no state.
A section that breaks one of these rules is refused by the writer, and by the reader whatever
its CRC says.

A section that keeps these rules can still say something else than the log, if a writer with a
fault wrote it. So each reading of the log compares it with the facts
from the first snapshot it reads. That first one has nothing before it, and is taken at its
word: for `verify` it is the oldest one retained, for a start that of the newest closed segment.
