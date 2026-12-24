# 25. The log is split into segments; series live on in a catalog

- Status: Accepted; refined by [0030](0030-dropping-series.md) (the
  catalog holds drops too, and shrinks through generations) and
  [0040](0040-compacted-segments.md) (a closed segment has a second form)
- Date: 2026-12-10
- Refines: [0009](0009-delivered-records-in-the-wal.md) and
  [0018](0018-one-source-of-truth-file-derived-files-allowed.md) (the
  store's durable state is no longer one file)

## Context

Retention (ADR 0019) deletes old data. One WAL file can only grow: the
oldest records can't be cut off its front portably. And a sample can't be
read without its series' definition, which sits in the record where the
series first appeared, possibly the oldest one there is. So deleting old
records needs two things: the log in pieces that can be deleted whole, and
the definitions kept somewhere that outlives those pieces.

## Decision

- **Segments.** The WAL is a sequence of files `wal/<first LSN, 20 digits>.seg`
  in the existing record format (ADR 0002, 0003).
- **The LSN stays global**: the byte offset in the whole log ever written.
  A segment's name is the LSN of its first byte, and each starts exactly
  where the one before it ended.
- **Rolling is by size, between batches.** The store calls
  `roll_if_needed()` after every batch and every delivery round; a segment
  that reached the limit (64 MiB by default) is closed and the next one
  starts. A segment may exceed the limit by one batch.
- **Gaps are corruption.** A closed segment must end where the next one
  starts; anything else means acknowledged records are gone. Leading
  segments may be missing: that is retention. Only the active segment's
  torn tail is cut (ADR 0003). A closed segment is immutable, so it is
  recovered strictly (`RecordFile.recover(strict=True)`): any invalid
  bytes in it, even after its last record, are corruption, and the file is
  left untouched. Only the oldest closed segment may be deleted.
- **The series catalog**, `series.catalog` (since ADR 0030 a sequence of
  generation files, `series.<LSN>.catalog`), is a second source of truth (a
  deliberate choice): every definition with the LSN of its WAL record, in the
  same record format. **WAL first, then the catalog**, each synced, then
  the caller hears of it. The catalog can lag the WAL (a crash between the
  two), never lead it. **Recovery reconciles**: catalog first; definitions
  whose segment is gone come from it, in LSN order; then every segment,
  and any definition the catalog lacks is appended to it before its event
  is passed on. A catalog entry the retained log contradicts, or holds and
  the log doesn't, is corruption.
- **It only grows.** Series IDs are never reused (next ID = highest + 1, as
  before); cleaning up dead series is future work. No longer so: ADR 0030
  drops series, and a dropped series leaves the catalog once its drop's
  segment is gone, with the next ID kept in the generation's header.
- A segment is deleted only once the catalog holds all its definitions.
  This holds by construction and is still checked, with an explicit raise
  (not an `assert`, which `python -O` strips): the delete can't be undone.
- A definition whose catalog entry wouldn't fit a record is refused by
  `encode`, before anything is written.

## Options

- **Per-segment LSNs** (each segment counting from 0). Rejected: every LSN
  stored today (transitions, deliveries, quarantine, receivers'
  deduplication keys) would change meaning, and two records could share
  one.
- **Punching holes** in one file (`fallocate(PUNCH_HOLE)`). Rejected: not
  portable (macOS has no equivalent with the same semantics), and the file
  still looks as large to every tool.
- **Rolling inside a batch, or a hard size cap.** A record can't span files,
  so a batch would end up in two segments, or batches would be cut early;
  the limit only sets retention's granularity, so it doesn't need to be
  exact.
- **Definitions carried forward in each segment's snapshot**, keeping the
  WAL the only source of truth. Considered and rejected in
  favour of the catalog: one place listing every series, independent of
  snapshots.
- **Catalog first, then the WAL.** A crash in between would leave the
  catalog with a series the log never got, indistinguishable from damage.

## Consequences

- The store's durable state is now many files plus the catalog. ADR 0018's
  "derived files" rule is unchanged; the catalog is the one exception it
  asked an ADR for.
- Two durable writes for a batch with new series, one for the rest.
- A crash between the WAL record and its catalog record makes the caller
  see an error for a durable batch: at least once, as elsewhere.
- The catalog grows with every series ever defined, as does the memory it
  costs (one LSN per series in the log's index of what is cataloged).

## Refinement (2026-12-12): a closed segment has two forms

ADR [0040](0040-compacted-segments.md). A closed segment other than the
newest is kept as `wal/<start:020d>.col`, a columnar record file that
expands back to exactly the segment's records, at the same LSNs. It
replaces the `.seg` once a durable `SegmentCompacted` fact names it. What
this ADR says of segments holds for both forms: they are named by their
start, deleted whole and oldest first, and chained by hash. One thing
differs: a `.col`'s offsets are its own, from 0 (`base_of` gives it 0, as
it gives a catalog generation), and the segment's LSNs are stored inside
it. So "an LSN is a byte offset" is true of the `.seg` the `.col`
replaced, and of every `.seg`, not of the `.col` file itself.

## Amended 2026-12-24: only the active segment may hold what the catalog lacks

"Any definition the catalog lacks is appended to it" holds for the active
segment. In a closed one it is damage, and the log is refused
(ADR [0078](0078-a-log-that-lost-data-is-refused.md)).
