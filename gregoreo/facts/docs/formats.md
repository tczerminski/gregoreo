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
snapshot, and the hot tail's snapshots by their `_VERSION`, with every file left
as it was. An older segment's snapshot, which comes right after its header, is
refused by `_VERSION` when it is first read, or by `gregoreo verify`. So a change
to a record's type raises a number too: a start does not read an older segment.

| File | What it holds | Module | Version | Decided in |
|---|---|---|---|---|
| any record file | records: a header (length, CRC) and a payload of at most 64 KiB, synced one by one; a torn tail is cut at recovery | `facts/infrastructure/wal.py` | none: the record frame is fixed | ADR [0003](../../../docs/adr/0003-sync-every-record-and-torn-tail-recovery.md), [0013](../../../docs/adr/0013-group-commit-one-record-per-batch.md) |
| `wal/<start>.seg` | a segment: its header, its snapshot, then the facts, as EVENTS records, BUNDLE records and records of single facts | `facts/infrastructure/event_log.py`, `facts/infrastructure/wire.py`, `facts/infrastructure/decision_codec.py`, `facts/infrastructure/bundle_codec.py` | none in its header | ADR [0025](../../../docs/adr/0025-segments-and-series-catalog.md), [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md) |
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

**The cause of a decision** is a `u8` in the audit and in a snapshot: 0 a sample, 2 a dropped series. Code
1 was a definition's. It is retired: refused as unknown, and never given to another cause (ADR
[0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).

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
| ABOUT | `u8` | 0: an alert; 1: a check's closing |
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

## The BUNDLE record

Record type 31 in a segment: facts reported together, whole or not there (ADR
[0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)). Little endian. A
`str` is its length as a `u16` and its UTF-8 bytes. Types 29 and 30 held one definition and one
removal; they are retired and refused as unknown.

| Field | Type | Meaning |
|---|---|---|
| AT | `i64` | when it was written, ms since the epoch, wall clock; the `at` of each fact |
| COUNT | `u32` | how many facts follow, at least 1 |

Then each fact:

| Field | Type | Meaning |
|---|---|---|
| KIND | `u8` | 1: a check was defined; 2: a check was removed |
| SIGNATURE | `u8` | what caused the fact, by its kind (below) |
| a distance for each role | `u64` | how many bytes before this fact the cited one begins, which is before this record |
| content | | KIND 1: LENGTH `u16`, at most 16,384, and the stored definition (below). KIND 2: CHECK `str`, VERSION `str` |

| KIND | SIGNATURE | Tag | Roles |
|---|---|---|---|
| 1 | 0 | `reported` | none: a first definition |
| 1 | 1 | `replacing` | `replaced`: the definition in force until now |
| 2 | 0 | `reported` | `defined`: the definition it ends |

**A fact's LSN** is that of its first byte, KIND: the record's LSN, 17 for the record's header, and
where the fact begins in the payload. The first is always 29 past the record. A distance counts back from
that LSN, not from the record's.

**No fact cites one of its own record.** With the record at R and the fact at F, a distance D is
sound only if 0 <= F - D < R. A client learns a fact's LSN from the answer to its bundle, so
a citation within the bundle is damage or a mistake (ADR
[0067](../../../docs/adr/0067-facts-form-a-causal-dag.md), Decision 7).

**A record has one fact about a check at most**, by its name, whatever the two kinds are. A bundle is one
decision about each check it names, and a removal and a definition of one check would be a
redefinition that says it replaced nothing (ADR
[0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)).

A payload has at most 65,536 bytes. Three facts in the record at LSN 1000, 355 bytes: `up` defined,
`hot` defined in the place of the definition at LSN 500, and `new@48bcbc1c83bafadc`, defined at
LSN 700, removed:

```text
00 b2 32 f2 9a 01 00 00                   AT 1765000000000
03 00 00 00                               COUNT 3

01 00                                     KIND 1, SIGNATURE 0: at LSN 1029
91 00                                     LENGTH 145, then `up` with threshold 0.5
7b 22 64 65 62 6f 75 6e 63 65 22 3a 6e 75 6c 6c
2c 22 6d 61 74 63 68 65 72 22 3a 7b 22 5f 5f 6e
61 6d 65 5f 5f 22 3a 22 75 70 22 7d 2c 22 6d 61
78 5f 67 61 70 22 3a 6e 75 6c 6c 2c 22 6e 61 6d
65 22 3a 22 75 70 22 2c 22 72 65 73 6f 6c 76 65
5f 64 65 62 6f 75 6e 63 65 22 3a 6e 75 6c 6c 2c
22 73 65 6d 61 6e 74 69 63 73 22 3a 31 2c 22 74
68 72 65 73 68 6f 6c 64 22 3a 30 2e 35 2c 22 74
79 70 65 22 3a 22 74 68 72 65 73 68 6f 6c 64 22
7d

01 01                                     KIND 1, SIGNATURE 1: at LSN 1178
a6 02 00 00 00 00 00 00                   `replaced` 678 back, LSN 500
95 00                                     LENGTH 149, then `hot` with threshold 65.0
7b 22 64 65 62 6f 75 6e 63 65 22 3a 6e 75 6c 6c
2c 22 6d 61 74 63 68 65 72 22 3a 7b 22 5f 5f 6e
61 6d 65 5f 5f 22 3a 22 74 65 6d 70 22 7d 2c 22
6d 61 78 5f 67 61 70 22 3a 6e 75 6c 6c 2c 22 6e
61 6d 65 22 3a 22 68 6f 74 22 2c 22 72 65 73 6f
6c 76 65 5f 64 65 62 6f 75 6e 63 65 22 3a 6e 75
6c 6c 2c 22 73 65 6d 61 6e 74 69 63 73 22 3a 31
2c 22 74 68 72 65 73 68 6f 6c 64 22 3a 36 35 2e
30 2c 22 74 79 70 65 22 3a 22 74 68 72 65 73 68
6f 6c 64 22 7d

02 00                                     KIND 2, SIGNATURE 0: at LSN 1339
7f 02 00 00 00 00 00 00                   `defined` 639 back, LSN 700
03 00 6e 65 77                            CHECK "new"
10 00 34 38 62 63 62 63 31 63             VERSION "48bcbc1c83bafadc"
38 33 62 61 66 61 64 63
```

With the 17 bytes of its header, the record is 372.

What a payload is refused for: a COUNT of 0, or one that is not how many facts there are; another
KIND, or a SIGNATURE its kind does not have; a distance that ends in this record,
0 included, or reaches past LSN 0; bytes that are no stored definition; a string that is no UTF-8; a second fact about one check;
a byte too few or too many. No log ever held anything before LSN 0, so that is damage and never
"beyond retention".

What a read of the log checks of a cited LSN (`CitedDefinitions`, `log_checks.py`):

| The cited LSN | What happens |
|---|---|
| in a segment that was read | a definition of that name must begin there, and for a removal of that version, or the log is refused as corrupted |
| below the first segment read, a full read (`verify`) | beyond retention: accepted, and `verify` says so |
| below the first segment read, a start | accepted: `verify` checks it |

Whether that definition was still in force is `DefinedChecks`' to refuse, in `ingest`.

## The audit log

`audit.log`, format 7 (ADR [0031](../../../docs/adr/0031-audit-log.md)). A client of the port reads
it to learn what it reports with a bundle
([port.md](port.md#bundle-5)). Everything is little endian.
A `str` is a `u16` length and that many bytes of UTF-8; `labels` are COUNT `u32`, then COUNT pairs of
NAME `str` and VALUE `str`, in the order of their names' bytes, no name twice.

`ingest` alone writes the file, by appending. A reader opens it for reading only and takes no lock.

### Its records

The file is records, one after another from its first byte:

| Field | Type | Meaning |
|---|---|---|
| CRC | `u32` | CRC-32, as in zlib and gzip, of LSN, TYPE and PAYLOAD, in this order. LENGTH is not in it |
| LENGTH | `u32` | bytes of PAYLOAD, at most 65,536 |
| LSN | `u64` | where this record begins in `audit.log`. It is no place in the WAL |
| TYPE | `u8` | 15: AUDIT_HEADER; 16: AUDIT |
| PAYLOAD | LENGTH bytes | |

The fields before PAYLOAD take 17 bytes, and the next record begins 17 + LENGTH further on. A record is valid
if all of it is there, LENGTH is within its bound, LSN is where the record begins, and the CRC fits.

**The first record is AUDIT_HEADER**, and there is no other of its type. Its payload has 17 bytes:

| Field | Type | Meaning |
|---|---|---|
| FORMAT | `u8` | 7 |
| LOG_ID | 16 bytes | the log's id, the same in every file of the log |

A reader refuses the whole file for any other FORMAT, and reads nothing after it: the number changes
whenever a reader of the one before would misread the file. A payload of 16 bytes is a LOG_ID alone, from
before there was a number, and is refused too.

**All others are AUDIT**:

| Field | Type | Meaning |
|---|---|---|
| FLAG | `u8` | 1: the write goes on in the next record; 0: it ends in this one |
| PART | bytes, to the end | at least 1; with FLAG 1 exactly 65,535 |

A *write* is what `ingest` appends at once: every entry of one bundle, for example. The PARTs of its
records, joined, are its entries. An entry may begin in one record and end in another, so a
reader joins the PARTs up to a FLAG of 0 before it reads any entry.

**The end of the file.** A reader takes whole writes only. These two are no damage, and nothing of them is
read, no SOURCE_LSN either:

- *a torn tail*: the bytes at the end are no valid record;
- *an unfinished write*: the last record has FLAG 1.

`ingest` is writing just then, or it was killed as it wrote. In the second case its next start cuts
the tail off and writes again what the log still gives. A reader reads again later. An empty file, or one
whose header is torn, is a log that is only being made.

**Damage** is bytes that are no valid record with a valid one beginning at any later byte, a valid record
of another TYPE, a FLAG over 1, a PART of another size than above, or entries that do not follow the
next section. A reader decides nothing by such a file. It first reads the file once more, from the
beginning: a start of `ingest` that cuts a tail and writes on during a read can look the same.

### Its entries

A write is entries, one after another, that use it up exactly:

| Field | Type | Meaning |
|---|---|---|
| SOURCE_LSN | `u64` | the place in the WAL of the fact that the entry tells of |
| KIND | `u8` | below |
| LENGTH | `u32` | bytes of BODY |
| BODY | LENGTH bytes | by KIND |

SOURCE_LSN never goes down from one entry to the next, and entries can share one: the fact is first, then
what followed from it. So a definition that replaced another is followed at its SOURCE_LSN by the
end of the version it replaced. A reader that has no use for a kind skips LENGTH bytes. A KIND that is not
here is damage, as format 7 has no other:

| KIND | Name | BODY |
|---|---|---|
| 0 | TRANSITION: an alert changed state | CHECK `str`, VERSION `str`, GROUP `labels`, FROM `u8`, TO `u8`, CAUSE `u8`, TIMESTAMP `u64`, then by CAUSE, below |
| 1 | CHECK_REMOVED | [a removed check](#a-removed-check-in-the-audit) |
| 3 | SERIES_DROPPED_OPERATOR | AT `i64`, NOTE `str`, COUNT `u32`, then COUNT times `labels` |
| 4 | SERIES_DROPPED_TTL | AT `i64`, COUNT `u32`, the lowest and the highest series id, each `u64` |
| 5 | RETENTION_FORCED: a segment was deleted | START `u64`, END `u64`, AT `i64`, REASON `str` |
| 6 | DELIVERED | [the DELIVERED record](#the-delivered-record) |
| 7 | SCRAPING_LEADER_CHANGED | TIMESTAMP `u64`, HAS_PREVIOUS `u8`, CLUSTER `str`, LEADER `str`, with HAS_PREVIOUS 1 PREVIOUS `str`, then the sample behind it: `labels`, VALUE `f64` |
| 8 | SCRAPERS_CONFIG_APPLIED | AT `i64`, ON `u8`, with ON 1 CLUSTER_LABEL `str`, REPLICA_LABEL `str`, FAILOVER_TIMEOUT_MS `u64` |
| 9 | CHECK_QUARANTINED | AT `i64`, FAILED_LSN `u64`, HAS_CAUSE `u8`, IDENTITY `str`, with HAS_CAUSE 1 the sample: TIMESTAMP `u64`, VALUE `f64`, LSN `u64`, `labels`; then ERROR_TYPE `str`, ERROR_MESSAGE `str` |
| 10 | DELIVERY_FAILED | AT `i64`, LSN `u64`, ABOUT `u8`, CHECK `str`, VERSION `str`, with ABOUT 0 GROUP `labels`; then ERROR_TYPE `str`, ERROR_MESSAGE `str` |
| 11 | DELIVERY_RESTORED | AT `i64` |
| 12 | SEGMENT_COMPACTED | START `u64`, END `u64`, SIZE `u64`, 32 bytes of SHA-256 |
| 13 | SERIES_PHASE_CHANGED: a series moved in its check's lifecycle | CHECK `str`, VERSION `str`, FROM `u8`, TO `u8`, CAUSE `u8`, HAS_WINDOW `u8`, TIMESTAMP `u64`, SINCE `u64`, COUNT `u32`, then by CAUSE, below |
| 14 | CHECK_DEFINED | [a definition](#a-definition-in-the-audit-and-in-a-snapshot) |

2 was the list of the checks in force. It is retired, and never given to another entry.

AT is wall clock and TIMESTAMP the time of a sample, or of the drop, both in ms since the epoch. FROM and TO
are 0 OK and 2 FIRING, and in kind 13 also 1 PENDING and 3 RESOLVING. With CAUSE 0, a sample, follow the
`labels` of its series and VALUE `f64`. With CAUSE 2, a dropped series, follow REASON `u8` (0: TTL, 1: an
operator), NOTE `str` and the `labels` of the series. ABOUT is as in the DELIVERED record. With HAS_WINDOW 0
SINCE and COUNT are 0.

### An example

An audit of 282 bytes. `up`, the smallest check below, is defined at LSN 900 of the WAL and removed at LSN 1200:

```text
cc cf 74 5b                               CRC
11 00 00 00                               LENGTH 17
00 00 00 00 00 00 00 00                   LSN 0
0f                                        AUDIT_HEADER
07                                        FORMAT 7
00 01 02 03 04 05 06 07                   LOG_ID
08 09 0a 0b 0c 0d 0e 0f

01 4b 0e 91                               CRC
aa 00 00 00                               LENGTH 170
22 00 00 00 00 00 00 00                   LSN 34
10                                        AUDIT
00                                        FLAG 0: the write ends here
84 03 00 00 00 00 00 00                   SOURCE_LSN 900
0e                                        KIND 14, a definition
9c 00 00 00                               LENGTH 156
00                                        SIGNATURE 0, the name's first
00 b2 32 f2 9a 01 00 00                   AT 1765000000000
91 00                                     LENGTH 145, then the definition

94 c6 89 e4                               CRC
2c 00 00 00                               LENGTH 44
dd 00 00 00 00 00 00 00                   LSN 221
10                                        AUDIT
00                                        FLAG 0
b0 04 00 00 00 00 00 00                   SOURCE_LSN 1200
01                                        KIND 1, a removed check
1e 00 00 00                               LENGTH 30
60 9c 33 f2 9a 01 00 00                   AT 1765000060000
02 00 75 70                               CHECK "up"
10 00 65 31 62 32 64 35 63 64             VERSION "e1b2d5cd41b197ca"
34 31 62 31 39 37 63 61
```

A client that reads it has LOG_ID `00` to `0f`, READ_UP_TO 1200, and no definition in force. Had the last
byte not come yet, the last record would be a torn tail: READ_UP_TO 900, and `up` in force
at 900.

## A definition, in the audit and in a snapshot

The stored form: the body of the audit's kind 14 since format 6, and the payload in a snapshot's
definitions in force since version 10 (ADR
[0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)). Little endian.

| Field | Type | Meaning |
|---|---|---|
| SIGNATURE | `u8` | 0: a name's first definition; 1: it replaced another |
| AT | `i64` | when it was written, ms since the epoch, wall clock |
| REPLACED | `u64` | with SIGNATURE 1 alone: the LSN of the definition it replaced, below its own |
| LENGTH | `u16` | how many bytes of definition follow, at most 16,384 |
| DEFINITION | bytes | the stored definition (below), to the end |

Its own LSN stands beside it, in the entry's SOURCE_LSN or the section's LSN. So REPLACED is an LSN
too, and no distance as in a BUNDLE record. The smallest check below, first of its name, takes 156
bytes. With threshold 0.7, in the place of the definition at LSN 500, it takes 164 and begins:

```text
01                                        SIGNATURE 1
00 b2 32 f2 9a 01 00 00                   AT 1765000000000
f4 01 00 00 00 00 00 00                   REPLACED 500
91 00                                     LENGTH 145
```

The check's name and version are not stored, here or in a BUNDLE record: they are read from the
definition, the version as the first 16 hexadecimal digits, in lower case, of its SHA-256. The bytes
are refused if the signature is another, if REPLACED is not below the definition's own LSN, if the
length is not what follows, or if they are no stored definition.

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

## A removed check, in the audit

The body of the audit's kind 1 since format 4, 30 bytes for `up@e1b2d5cd41b197ca`. Little endian.

| Field | Type | Meaning |
|---|---|---|
| AT | `i64` | when the fact behind the entry was written, ms since the epoch, wall clock |
| CHECK | `str` | |
| VERSION | `str` | |

Two facts have this entry, each at its own LSN and with its own AT: a `CheckRemoved`, and a
`CheckDefined` that gives a name another version, for the version it ends. It is never the time the entry
was written: a start writes the entries a crash kept back, and they must be the same bytes. The
definition a fact cites is not in the entry. Beside a `CheckDefined` that replaced nothing (SIGNATURE 0) the
entry is refused: a name's first definition ended no version.

## What is owed, in a snapshot

Since version 7 the snapshot begins with its LSN (`i64`) alone; up to 6 a delivery position
followed it. Its section of what is owed is a `u32` count and as many notifications, whole, in
the order they are sent in: by LSN, at one LSN closings first, then by identity and group. Each
is there once, and each was decided at an LSN of 0 or more, before the snapshot's. Any other section is refused.

## The alerts, in a snapshot

The state each alert was last decided to be in, right after the series' newest times and before what
is owed (ADR [0027](../../../docs/adr/0027-snapshot-at-the-start-of-each-segment.md),
[0089](../../../docs/adr/0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)).
A `u32` count, then for each alert, ascending by identity and then by group:

| Field | Type | Meaning |
|---|---|---|
| IDENTITY | `str` | the check, `name@version` |
| GROUP | labels | a `u32` count, then a name and a value for each, both `str` |
| LSN | `i64` | of what was decided last |
| STATE | `u8` | 0 OK, 2 FIRING |

An alert that is OK is there too, so that a `Delivered` of an older decision, read after the snapshot,
does not open it again. Every alert is of a definition in force (the last section), and its LSN is not
below that definition's, and below the snapshot's. Any other is refused by the writer, and by the
reader whatever the CRC says. Nothing is there of a check that ended. Up to version 10 a second list followed, with the identity
and the LSN of each check that ever did.

One alert of the check `up` above, for the group `host="a"`, that fired at LSN 600, is 47 bytes with
the count:

```text
01 00 00 00                               COUNT 1
13 00 75 70 40 65 31 62 ... 63 61         IDENTITY up@e1b2d5cd41b197ca
01 00 00 00                               GROUP, one label
04 00 68 6f 73 74                         host
01 00 61                                  a
58 02 00 00 00 00 00 00                   LSN 600
02                                        STATE FIRING
```

## The definitions in force, in a snapshot

The last section, since version 10 (ADR [0085](../../../docs/adr/0085-a-checks-definition-is-a-fact.md),
[0086](../../../docs/adr/0086-a-checks-removal-is-a-fact-that-cites-its-definition.md),
[0087](../../../docs/adr/0087-a-bundle-of-reported-facts-is-one-record.md)). It alone says
which checks run at the snapshot's LSN. Little endian:

- NEWEST_END `u64`: the LSN of the last fact that ended an entity, today the last removal of a check,
  or 0 if there never was one. Below the snapshot's LSN, and the LSN of no definition in the section.
- COUNT `u32`, then for each definition, ascending by the UTF-8 bytes of the check's
  name (so `a` comes before `a-b`):

| Field | Type | Meaning |
|---|---|---|
| LSN | `u64` | of the fact that defined it, below the snapshot's |
| LENGTH | `u32` | how many bytes of payload follow |
| PAYLOAD | bytes | the definition, as in the audit (above) |

Each name is there once, and each definition has an LSN of its own. The LSNs in REPLACED are other ones
again: none is the LSN of a definition in the section, none is NEWEST_END (unless that is 0, none), and no
two are the same. What was replaced is in force no more, and one definition ended it, not a removal.

The definition of `up` above,
defined at LSN 300 and written at 1765000000000, is the whole section of a shard
with that one check, whose last removal was at LSN 1200, in 180 bytes:

```text
b0 04 00 00 00 00 00 00                   NEWEST_END 1200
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
fault wrote it. So each reading of the log compares it, NEWEST_END included, with the facts
from the first snapshot it reads. That first one has nothing before it, and is taken at its
word: for `verify` it is the oldest one retained, for a start that of the newest closed segment.
