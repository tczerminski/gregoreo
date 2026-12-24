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
| `wal/<start>.seg` | a segment: its header, its snapshot, then the facts as EVENTS records | `facts/infrastructure/event_log.py`, `facts/infrastructure/wire.py`, `facts/infrastructure/decision_codec.py` | none in its header | ADR [0025](../../../docs/adr/0025-segments-and-series-catalog.md), [0049](../../../docs/adr/0049-decisions-are-facts-in-the-wal.md) |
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
