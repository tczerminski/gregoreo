# 40. Compacted segments: closed history as columns, built in a child, committed by a fact

- Status: Accepted; amended 2026-12-12 by [0042](0042-local-recovery.md)
  (a start expands no `.col`; `SegmentCompacted` carries the size; the
  rule a range read holds a record to); noted 2026-12-13: `threshold` is
  the only check type ([0043](0043-one-check-type.md)); measured
  2026-12-13 against VictoriaMetrics on the same samples
  ([0041](0041-codec-corpus.md)); "The read API" overtaken by
  [0045](0045-query-process-and-explain.md) and
  [0065](0065-one-directory-per-process.md); the writer's syncs per roll
  measured again on Linux, 2026-12-20; amended 2026-12-22 by
  [0072](0072-ingest-has-one-thread.md): how a compaction is driven; amended
  2026-12-26 by [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md):
  what a check subscribed again gets back;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  checks do not warm up
- Date: 2026-12-12
- Refines: [0025](0025-segments-and-series-catalog.md) (a segment has two
  forms), [0027](0027-snapshot-at-the-start-of-each-segment.md) (the head
  and the hash chain, kept through compaction),
  [0029](0029-retention-ttl-per-tenant.md) (checks warm up from the hot
  tail, not from everything retained),
  [0032](0032-serve-and-query-are-separate-processes.md) (the format and
  the read API the query process will use),
  [0031](0031-audit-log.md) (one more audited fact)

## Context

A closed segment holds its samples as WAL records: about 25 bytes per
sample, every series interleaved in arrival order. That layout is right for
writing (one record per batch, ADR 0013) and for replay (in log order), and
wrong for the two readers to come:

- **Dashboards** (the query process, ADR 0032) ask for a few series over a
  time range. In a `.seg` they must decode every record to find them.
- **Cold storage** (the next project) moves closed segments to object
  storage and keeps them for years. Whatever format a closed segment has is
  the format paid for, per byte, for that long.

Prometheus and VictoriaMetrics store about 1 to 2 bytes per sample (the
figures they publish, for their own workloads; on the same samples as
gregoreo, VictoriaMetrics stores 0.41 to 0.46, and gives 1.5 to 1.6% of all
the values back changed in their last digits, ADR [0041](0041-codec-corpus.md))
by keeping each series' samples together (columnar) and encoding times and
values for what they are. The goal here was the same, with gregoreo's
rules kept: the WAL stays the only source of truth, compaction is lossless
down to every bit and every LSN, alert latency doesn't move, and every
crash leaves exactly one valid form of each segment.

## Decision

### What is compacted, and when: every closed segment but the newest, oldest first

The newest closed segment and the active one are the **hot tail**: they
stay plain `.seg` files. Every older segment becomes a **`.col`**
(`wal/<start:020d>.col`), one at a time, oldest first. After every roll,
and after every compaction ends, the next older `.seg` is compacted, so a
backlog (a store opened with many `.seg` files, or a builder slower than
the rolls) drains in order.

- **Why the hot tail stays WAL.** Checks work on fresh data (the project's
  framing): they warm up from the hot tail only (below), so alerting never
  decodes a `.col`. And the newest closed segment was already kept for
  warm-up by ADR 0029, so nothing it was promised moves.
- **Why oldest first.** Retention deletes oldest first, so it meets
  compacted segments first, and "every closed segment but the newest is a
  `.col`" stays a plain rule with no holes in it.
- **A segment longer than `MAX_COL_SPAN` (2 GiB) stays a `.seg`.** It is
  skipped, not refused, so the ones after it still compact. 32 times the
  64 MiB default: no real configuration meets it (see "Format bounds").

### The `.col` is a record file, appended by the writer

The medium, in memory and on disk, knows only record files: `open`,
`append`, `read` from an offset, `delete` (ADR 0023, 0039). It has no
rename and no blob. So a `.col` is a sequence of ordinary WAL records, each
under its CRC and the 64 KiB payload cap, at offsets of its own from 0
(`base_of` gives a `.col` 0, as it gives a catalog generation; the
segment's LSNs are stored inside it):

```
COL_HEADER     VERSION | LOG_ID | START | END | PREV_HASH | CHAIN_HASH
SEGMENT_HEADER, SNAPSHOT*, SNAPSHOT_END      the segment's head, verbatim
COL_BLOCK*     blocks of one series' samples, packed up to COL_RECORD_TARGET
COL_RECORDS*   every record that isn't a sample (definitions, facts, ...)
COL_FRAME*     how the segment's records were grouped (group commit)
COL_INDEX*     per block: series, record offset, place in the record,
               count, time range, value range
COL_END        INDEX_OFFSET | INDEX_COUNT | PHYSICAL_HASH
```

The three streams (`COL_RECORDS`, `COL_FRAME`, `COL_INDEX`) are each one
zstd frame, cut into full 64 KiB records (the last shorter). `COL_END` is
last and of a fixed size, so a reader finds it at the file's end without
reading anything else, and follows it to the index. The exact byte layout
is in the docstring of `gregoreo/infrastructure/compacted.py`.

**A `.col` is complete once `COL_END` is durable**: the same rule as a
catalog generation's `CATALOG_END` (ADR 0030). Without it, it is
unfinished work, which recovery deletes.

**A `.col` replaces its `.seg`; it is not a second source of truth.** It
is the same segment in another form, holding nothing the WAL didn't, and
once committed the segment's only copy. So it stays within "one source of
truth, derived files allowed" (ADR 0018): the WAL is the segments in
`wal/`, in either form. A `.col` still being written sits beside its
`.seg` until the commit, and recovery removes whichever form lost.

- **Why a record file.** No new medium capability and no new system call,
  so the system-call sweep, `MemoryMedium` and `for_each_failure` cover the
  whole write side unchanged. Each block gets a CRC for free, and a
  selective read reads one record by its offset. Object storage, where
  cold storage puts these files, has no atomic rename either; "complete
  once its end is durable" doesn't need one.
- **Options rejected.**
  - *A blob written to a temporary file and renamed* (the first draft): a
    rename in both media, in `FileOps` and in the sweep's model, and a
    different commit again for cold storage.
  - *The child writing the file itself*: a second writer in the data
    directory, which the `flock` exists to prevent, and a write that can't
    run against `MemoryMedium`.
  - *Raising the 64 KiB record cap for `.col` files*: a second record
    format, in the format kept for years. Instead, bounded blocks: a busy
    series has as many blocks as it needs, each with its own index entry,
    so a short query over it decodes only the blocks in range (Prometheus'
    chunks and VictoriaMetrics' blocks are bounded for the same reason).

#### Packed records, because every append is synced

Every append on a medium is synced (ADR 0003, 0039), so a `.col` costs the
writer thread **one fsync per record**. The first layout had one record
per block, which made fsyncs scale with the number of series: 100,000
series, 100,000 syncs per roll. So blocks are packed, greedily and
in order, into `COL_BLOCK` records of up to `COL_RECORD_TARGET` (64 KiB),
and the index locates a block by its record's offset and its place inside
the record. Fsyncs now scale with the `.col`'s size, about one per 64 KiB.

Three units, three sizes: the block is the unit of encoding (at most
`MAX_BLOCK_SAMPLES` = 4096 samples), the record the unit of integrity (its
CRC) and of sync, the file the unit of the physical hash.

- **Why 64 KiB.** It is the WAL's own cap, so no second cap exists, and a
  selective read reads at most 64 KiB around the block it wants. 1 MiB
  would mean about 16 times fewer fsyncs, but up to 1 MiB read per block
  and a cap per kind of file. An unsynced-append capability (two fsyncs a
  file) is the other way out; it is a new medium capability, which the
  record-file form exists to avoid, so it is deferred to the Rust port and
  its benchmarks. The measured cost is below ("Measurements").
- **`COL_RECORD_TARGET` is part of the on-disk format, not a tuning
  knob.** A stream is cut every `COL_RECORD_TARGET` bytes and blocks are
  packed greedily under it, and `expand` holds a file to exactly that cut
  (every stream record but the last that long) and that packing. A `.col`
  written under one value is refused under another (`WalCorrupted`, a
  start exits 65) as soon as one of its streams spans two records, in
  either direction (`test_col_record_target_is_part_of_the_format`).
  Changing it needs a `FORMAT_VERSION` bump, with a reader for each
  version, or a migration of every `.col`.
- **If `COL_RECORD_TARGET` is ever lowered below 64 KiB**, `expand` must
  also refuse a block larger than it: today a block is bounded by the
  record cap, which equals the target.

### The codec: VictoriaMetrics' style, chosen

Inside a block (`gregoreo/infrastructure/column_codec.py`):

- **Timestamps: delta-of-delta, zigzag, varints.** A regular scrape
  interval makes every delta-of-delta 0, one byte each before zstd and next
  to nothing after.
- **Values: decimals at one exponent per block, delta-of-delta, zigzag,
  varints.** Each float becomes the shortest decimal that reads back as the
  same double (Python's `repr`, Rust's `ryu`): 0.1 is mantissa 1, exponent
  -1. The block takes the smallest exponent its values need, so every
  mantissa is an integer at it and deltas between them mean something
  (12.3 then 13.0 are 123 and 130 at exponent -1). Mantissas take
  delta-of-delta too: no worse than plain deltas for gauges, and a counter
  growing at a steady rate becomes zeros.
- **A raw fallback, flagged per value in a bitmap**: NaN (any payload:
  Prometheus' staleness marker is one), ±Inf, -0.0, and a value whose
  mantissa at the block's exponent doesn't fit an int64 (1.5 next to
  1e-300). It costs 8 bytes and stays exact. A bitmap of zeros (no raw
  value, the usual case) shrinks to nothing under zstd.
- **Then zstd**, from the standard library (`compression.zstd`, Python
  3.14), at its default level, per block, so a reader decodes one series
  without its neighbours.
- **A zero is a decimal, (0, 0), and takes part in choosing the exponent.**
  So one `0.0` among round values (an idle rate, a gauge at rest, next to
  thousands) pulls the block's exponent down to 0, and every other
  mantissa grows by the zeros it no longer shares: 4096 round thousands
  take 6,375 bytes after zstd, 10,924 with 2% zeros among them (the final
  review's measurement). Still lossless, and still far below the WAL's 25
  bytes a sample; the node_exporter figures below include real zeros. This
  is format version 1, deliberately: a zero that fits any exponent, or a
  per-block list of exceptions kept out of the exponent, changes what the
  encoder writes and what the canonical decoder accepts, so it is a
  `FORMAT_VERSION` 2 candidate, with a reader for both, if real data shows
  the cost.

Rejected: **Gorilla** (bit-level packing is slow and
error-prone in Python, and zstd over it adds little), **OpenZL** (a young C
library with no stdlib binding: a native dependency, and an external
contract for data kept for years; it can be measured later against these
streams).

**Canonical, checked by re-encoding.** Every input has exactly one
encoding, and a decoder accepts only that one: what it decodes must
re-encode to the same bytes, or it raises `WalCorrupted`. The rest of the
form (the smallest exponent, no raw value that has a decimal, padding bits
zero) is checked by re-encoding rather than by restating each rule: the
encoder is the rule. The Rust port will check the rules explicitly, which
is faster; this Python version is the readable reference (ADR 0022, 0036).

**Its known weak spot.** A full-precision random float (no short decimal)
costs about 9.25 bytes, more than its 8 raw bytes: a 17-digit mantissa's
varint plus deltas that don't shrink. The fix, if real data shows it
matters, is a per-block all-raw mode. The node_exporter run below has real
gauges of this kind; it shows that it doesn't (0.7% of the block bytes).

### Lossless, proven by the builder; integrity, not authentication

The builder rebuilds every logical record of the segment from the `.col`
(`compacted.expand`) and compares them with the `.seg`'s records, byte for
byte, LSN for LSN, before it hands anything over. A `.col` that fails is
never written. `expand` puts back each record's exact bytes: the record
frame says which entries each EVENTS record held, in which order, so the
CRCs and the hash chain come out identical.

Two hashes, with different jobs:

- **The chain hash** (sha256 over the logical records, ADR 0027) is in
  `COL_HEADER` and is the same as the `.seg`'s: the next segment's
  `PREV_HASH` still chains to it. It is what stays reproducible: any
  implementation that writes the same records gets it.
- **The physical hash** (sha256 over every `.col` record before `COL_END`,
  as written) is integrity of this file: cold storage will check uploads
  and downloads with it, and `SegmentCompacted` names the file by it. It is
  not reproducible from the records, and need not be: zstd's output varies
  with level and library version, and a Rust crate won't reproduce
  Python's frames. **The canonical bytes are the uncompressed streams**,
  which is what the fuzz tests hold to ("re-encodes to the same bytes"). A
  `.col` written by Rust carries its own hash in its own fact.

Both are **integrity, not authentication**: an unkeyed sha256 catches torn
or flipped bytes, and anyone who can write to `wal/` can also recompute
it. Protecting the data directory is the filesystem's job.

**A block's times strictly increase, and every reader of a block checks
it** (`compacted.read_block`, which `select` and `expand` share). A
series' samples are in strict time order (the registry refuses one that
isn't newer, `OutOfOrderSample`), so a block `build` writes is too, and a
series' blocks follow each other in time (`expand` holds the blocks to the
index order a range read requires). A block whose count and first and last
times match its index entry, but whose times in between repeat or go back,
is a forgery past the physical hash; without the check, a range read
returned its samples twice or out of order, and only `expand` refused it,
by the chain hash. Checked on the WAL's u64 times, not in the codec: the
codec holds times as int64, where a time of 2^63 or more is negative, so a
series crossing 2^63 would read as going back. This is part of format
version 1: `build` refuses a segment whose series' samples don't strictly
increase (`CompactionFailed`, the `.seg` stays), which only a store that
bypassed its registry could write. A `.col` already on disk that breaks
the rule is a damaged log like any other: a live read raises `WalCorrupted`
and ingest stops, and recovery refuses to start (exit 65). Options were to
skip the bad block (a silent hole in the data) or to accept it (duplicate
or reordered samples in answers); refusing is the WAL's rule for every
other damage, and no `.col` that `build` wrote can break it.

### Format bounds: constants of the format, checked before anything is inflated

A few bytes of zstd can ask for gigabytes, and a forged `COL_END` can be
resealed (the hash is unkeyed). So every allocation a `.col` can ask for is
bounded by a constant of the format, checked before decompression:

- **`MAX_COL_SPAN` = 2^31**: `END - START`, the segment's length, which
  bounds the `COL_RECORDS` and `COL_FRAME` streams (neither is larger than
  the segment's records). `expand` and `read_header` refuse more
  (`WalCorrupted`), `build` refuses it (`CompactionFailed`), and
  `compactable()` skips such a segment. Options were the file's size times
  zstd's best ratio (no bound: run-length blocks reach ratios in the tens
  of thousands) or the store's configured `segment_size` (it can change
  between runs, so a valid `.col` would be refused after a restart with a
  smaller one).
- **`MAX_BLOCK_SAMPLES` = 4096**: samples per block. A block that would
  still be over the record target (incompressible values) is halved until
  it fits. It bounds a block's inflation too: a `.col` block is inflated to
  at most `max_block_streams(4096)` bytes (about 82 KiB: a 10-byte varint
  per timestamp and per value, the bitmap, the count), and its count is
  refused as soon as it is read, before a timestamp is decoded
  (`column_codec.decode_block(payload, max_count)`). Options were checking
  the count after decoding the whole block (what this did: a few KiB of
  forged zstd could make each block inflate 16 MiB and decode millions of
  varints before its count was refused) or this.
- **`MAX_BLOCK_STREAMS` = 16 MiB**: a block's uncompressed streams, the
  zstd-bomb guard of the codec alone (a block with no count bound). Far
  above any real block.
- **`COL_RECORD_TARGET` = 64 KiB** is a constant of the format too, though
  not a bound against inflation: it fixes where streams are cut and how
  blocks are packed, and `expand` checks both ("Packed records" above).

### Who builds, who writes, who commits

> The writer thread, its posted items and the spawn pool are superseded: see
> "Amendment (2026-12-22)" at the end. The order of the protocol holds.

The protocol (`gregoreo/infrastructure/compactor.py`):

1. **Build, in a child process.** `ingest` keeps a one-worker spawn pool.
   The child reads the closed `.seg` by path (it is immutable once
   closed), builds the `.col` records, proves them lossless, and sends them
   back. The child only reads.
2. **Write, on the writer thread, in slices between batches.** The answer
   reaches the writer as an item on its queue (`Writer.post`); that item
   opens the job (`compaction_begin`), and each later item appends one
   slice of at most 256 KiB (`compaction_write`) and posts the next. A
   batch that arrives meanwhile is written between two slices.
3. **Commit, on the writer thread.** `compaction_commit`:
   - **seals** the `.col`: a check only, no sync (each record was synced as
     it was appended). It checks the last record is `COL_END` and that the
     hash it carries equals the hash the log computed over what it wrote,
     and that both equal the builder's (and, since ADR 0042, that its
     header's chain hash is the manifest's for the segment). A mismatch
     aborts the job: the `.col` is deleted, the `.seg` stays.
   - **appends the fact** `SegmentCompacted(start, end, physical_hash)`,
     synced, dispatched to projections and audited (audit kind 12; its body
     is the fact's WAL payload, `START u64 | END u64 | PHYSICAL_HASH 32s`,
     as a `RetentionForced`'s body is its payload; `SIZE u64` after `END`
     since the amendment below);
   - **retires** the `.seg`: the log switches the segment to its `.col`,
     then deletes the `.seg`.

   The order is the invariant: the `.col` complete and durable, then the
   fact, then the delete. Every crash point leaves one form recovery
   accepts.

Why each part:

- **A child process builds.** Its own interpreter, so it doesn't compete
  for the GIL and the writer is never slowed (goal: alert latency
  unaffected). Nothing new to deploy, and a crashed or hung child doesn't
  take `ingest` down. Rejected: building on the writer thread at the roll
  (seconds of stalled ingestion and checks), a thread in `ingest` (GIL
  contention, ADR 0032's reason), a separate process that commits on its
  own (a second writer on the medium). Spawn, not fork: a fork copies
  `ingest` mid-flight. In Rust the child becomes a thread, and the protocol
  stays.
- **The child reads by path; the builder is a pure function.** The writer
  sending the segment's records over the pipe would push tens of MiB
  through the writer thread. So `build` is `records -> .col records`, with
  no medium in it: property tests cover it in-process, and the sweeps
  cover the writer's half (everything that changes the medium).
- **Work reaches the writer as posted items, never a timer.** The writer's
  invariant is "no store work of its own between batches". Waiting for
  traffic alone would leave an idle tenant's compaction unfinished; a
  timer would be work no event caused. A posted item is ordered with the
  batches, and the steps are store methods, so tests and sweeps drive them
  deterministically with no writer and no child.
- **The append checks what recovery checks.** `TenantLog.append` refuses a
  `SegmentCompacted` that doesn't commit the open, sealed job with that
  `.col`'s hash and the segment's end, before writing it. Recovery refuses
  a log whose fact names a missing, unfinished or other `.col`, so writing
  such a fact would turn a caller's bug into a log that never starts again.
- **An abort is refused once the fact is durable** (`ValueError`, deleting
  nothing). After the fact, the `.col` holds the segment; deleting it would
  leave a fact without its file. What remains is to retire.
- **Retention cancels an open job.** A disk limit exists for when the disk
  fills; a slow builder must not hold it back. A segment deleted while
  being compacted takes its partial `.col` with it; the job's next step
  answers False and the Compactor drops it.
- **A failure is never a fail-stop.** A build that raises, a child that
  dies, a build past the 10-minute timeout, a pool that can't start, or a
  cancelled job: a WARNING, and the `.seg` stays, valid. A failure of the
  writer's own appends or sync to the `.col` is different: that is the
  log's disk, and it is fail-stop (exit 70) like any other write.
- **The retry delay (60 s) applies per segment.** It holds back a retry of
  the same segment, so one that fails every time doesn't spawn in a hot
  loop. If retention deleted that segment meanwhile, the next one starts
  at once: a global pause stalled every later segment for nothing (the
  LazyFS run, with a 2 s TTL, showed it).
- **Head-of-line blocking is accepted, and made visible.** Oldest first
  means a segment that fails every time holds back every newer one, until
  retention deletes it (with no TTL and no disk limit, never). Skipping it
  would leave a `.seg` among `.col`s and break the rule above; a segment
  that never builds is a builder bug or damage, which should be seen, not
  stepped around. So each WARNING names the stuck segment and the backlog
  behind it (`N segments (B bytes) not compacted`). Next: a
  `compaction_stuck` problem fact at `/status` (ADR 0038), not built yet.

### Recovery: the fact decides, after the whole log is read

A segment may be found as a `.seg`, a `.col`, or both (a crash inside the
commit). Recovery reads a segment from its `.seg` while there is one (both
forms hold the same records), and through `expand` otherwise: strict and
whole, with the physical hash and the chain hash checked.

Which form holds is decided **after** the whole log is read, because the
`SegmentCompacted` that settles a segment lives in a newer segment:

- a durable fact: the `.col` holds, and must be there, complete and of the
  fact's hash, or recovery refuses (`WalCorrupted`, exit 65); a `.seg`
  beside it goes;
- no fact: the `.seg` holds, and a `.col` beside it (complete or not) goes;
  a `.col` with no `.seg` and no fact is what no crash of ours leaves, and
  is refused.

Deletions happen in `finish_recovery`, after the last possible refusal, so
a refused start leaves the medium exactly as found (ADR 0024, 0038).
Rejected: deciding each segment's form while it is read. The fact that
settles a segment is in a newer one, so a form chosen then would be a
guess, and a deletion made then could not be undone by a later refusal. A
`.col` whose header names another log is **refused, never deleted**:
gregoreo doesn't delete data it can't account for (ADR 0039's stray-file
rule, made strict for a file that looks like ours).

A start is slower: recovery decodes every `.col` (the chain check, the
catalog, the quarantine pre-pass all read every retained segment). A slow
start was accepted; trusting the header's chain hash without
decoding every block is a later optimization.

### The hot tail: checks warm up from the newest closed segment on (narrows ADR 0029)

ADR 0029 said a check that starts warms up "from what is retained". Now a
check warming up (a subscribe, a new identity, and at recovery a check
with no snapshot section) replays samples **from the start of the newest
closed segment on**, the hot tail, whatever form the older segments are
in.

- **By position, not by form, and the same on subscribe and on restart.**
  Skipping `.col` files would make decisions depend on how far the child
  had got, and a compacted store would decide unlike an uncompacted one.
  By position, decisions are the same with and without compaction. It
  changes decisions for any store with more than two segments, compacted
  or not: that is what was decided ("checks work on fresh data").
- **Only samples are held back.** Series definitions, drops, HA leader
  changes and quarantine facts still come from the whole log: a literal
  read from the hot tail would lose series defined earlier.
- **A check removed from config and added back is a new check.** If a
  config removes a check and a later config brings it back with no roll in
  between, the newest snapshot still holds the old object's section. It is
  ignored: `CheckClosing` closed that identity, and the memory would
  reach back across a time the check didn't exist. The returning check
  warms up from the hot tail, as any first-time add does.
- **Subscribing the same identity again with no roll since restores the
  older section at the next restart.** `subscribe` is a tool for tests and
  embedding, not a config path, and at-least-once delivery makes a
  repeated notification harmless. Documented, not guarded. (Amended
  2026-12-26: it cannot happen. A start whose config lacks the
  check writes its removal, and the section from before it is ignored, as
  above; and a check only subscribed has no section. ADR
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md).)
- **Hot tails agree across stores only where their segment boundaries
  do.** A store that compacts writes `SegmentCompacted` facts, which take
  space, so its rolls land at other samples. The equivalence tests compare
  a compacting store with a reference that commits the same facts but
  keeps the `.seg` files (`KeepingLog`, `tests/stores.py`).
- **A check type with no snapshot codec would keep a stale FIRING after a
  restart**: the samples that opened its alert may lie before the hot tail.
  No production type lacks a codec (`ThresholdCheck` and `NOfMCheck` both
  have one). Documented here, not guarded: a guard would refuse a check
  type for a defect none has. (2026-12-13: `NOfMCheck` is removed, and
  `ThresholdCheck`, the only type, has a codec; ADR
  [0043](0043-one-check-type.md).)

### The read API

Overtaken by [0045](0045-query-process-and-explain.md) and
[0065](0065-one-directory-per-process.md): `query` reads through its own
readers (a `LogFollower` under a `SeriesCache`), not through
`TimeSeriesStore.read_series`, and `ingest` keeps no read API for it. The
two layers below are what exists in `ingest` and `facts` today.

Series and time range in, samples out, in two layers:

- **`TenantLog.read_series(series_ids, start_ts, end_ts) ->
  Iterator[tuple[int, int, float]]`**: `(series_id, timestamp, value)` of
  every retained sample of those series with `start_ts <= timestamp <
  end_ts`. Segments oldest first; within a segment by series id, each
  series in time order: the `.col`'s own order, so a `.col` is read in one
  pass over its index, and a `.seg` is sorted into it. Lazy, segment by
  segment, so **not to be held across a write**: a roll's retention may
  delete a segment it has yet to reach. A plain read of what is stored,
  with no clock.
- **`TimeSeriesStore.read_series(matcher, start_ts, end_ts) ->
  list[tuple[SeriesId, Labels, Sample]]`**: the shape `latest` answers in,
  for live series matching the labels; dropped series left out. A list,
  so it is whole when it returns. It applies the TTL at read time, by the
  predicate a start's eviction uses ("live equals restart", below).

Options rejected:

- **An iterator at the store layer too**: lazier, but held by an HTTP
  handler across writes it would meet the retention hazard above, and the
  TTL filter would apply at a later clock than the call's.
- **Time order across series** (merge by timestamp): what a range query
  shows, but a `.col` would then be read as a k-way merge of every
  asked series' blocks rather than one pass over its index; a caller that
  wants time order sorts the samples it asked for.

Dropped series (ADR 0030) stay in a `.col`'s blocks until their segment
is deleted, as they stay in a `.seg`; the store's read leaves them out
through the registry. The read API runs in-process for now. A consistent
view for a reader in another process (the query process) during a commit
or a retention delete is that process's design problem; the commit order
leaves it open by deleting the `.seg` last.

How each form is read:

- **A `.col` is read from its end**: `COL_END` at the file's end minus its
  fixed size, then the index records it points at, then the header. Only
  the blocks of the asked series whose time range overlaps the read's are
  read and decoded. The index order is checked (series, then time, no
  block named twice, a series' blocks apart in time), a decoded block
  must match its entry (series, count, first and last time), and its times
  must strictly increase. What a range read can't see is an omission (an
  entry left out, or a time range that makes it skip its block): that is
  caught by `expand` at build, and afterwards found by `gregoreo verify`
  (the full read), which checks the index against the blocks. A start no
  longer expands a `.col` (ADR 0042, and the amendment below).
- **The record a range read decodes from must frame exactly as `expand`
  frames it**, and the entry must be one of its blocks (amendment below).
- **A `.seg` is scanned**: every record decoded. These are the hot tail,
  plus any backlog the builder hasn't reached, which can be more than two
  segments under head-of-line blocking or with no compactor at all.
- A segment whose newest sample is older than the range is skipped
  unread, whatever its form.

### Retention deletes a `.col` without decoding a block

Retention deletes the oldest segment at a roll, on the writer thread, and
the log's delete needs two things of it: each series' newest sample time
(the store trims memory by it, ADR 0029's amendment) and its definitions
and drops (the catalog check, ADR 0030, that keeps a deleted segment from
bringing a series back). A `.seg` gives both by reading it. A `.col` gave
both by `expand`, which decodes every block: 1.66 s for an 8 MiB segment,
against 0.31 s for the same segment as a `.seg` (see "Measurements"). Every
deleted segment is a `.col` now, so every TTL or disk-limit deletion
stalled ingestion and checks that long: a late alert, which compaction
must never cause.

So a `.col` is **skimmed** (`compacted.skim`): the newest time per series
comes from the index (each series' last block's `MAX_TS`; a series' blocks
are in time order), the definitions and drops from `COL_RECORDS` and
`COL_FRAME`, put back at their LSNs by walking the frame (a sample's entry
has a fixed size, so its bytes count without its values). Checked: the
file (each record at its offset, the physical hash, the header against
the segment's), its layout, the index order, and the frame and records
against the segment's end, as `expand` checks them. Not checked: the
blocks, and so the chain hash, which is over the rebuilt records.

- **Why that is enough.** The physical hash catches every torn or flipped
  byte, a block's included, so bit rot still stops the deletion (the store
  fail-stops, and a restart refuses the log, as before). What gets past it
  is a forgery (the hash is unkeyed), and a forged block in a segment
  being deleted is deleted with it. A forged index entry would trim a
  series' samples in memory by a wrong time until the next start, which
  expands every `.col` and refuses the forgery.
- **Options rejected.** `expand`, everything checked, at the stall above.
  The index alone, no `COL_RECORDS` or `COL_FRAME`: no catalog check.
- **The differential.** On every segment `build` writes, what `skim` says
  equals what `expand`'s records say (`tests/test_compacted.py`, with
  several blocks per series too), and the fuzz holds `skim` to `expand` on
  damaged files: it may accept one `expand` refuses (a block forged past
  the hash), never refuse one `expand` accepts, and on those it agrees.

### `ingest` binds before its writer starts

> Superseded: there is no writer to start. See "Amendment (2026-12-22)".

`ingest` posts one `maybe_start` as it starts, for a backlog the last run
left, so the writer can run a posted item before any request reaches it.
A failure there (a disk error creating the `.col`) is a log failure, and
the fail-stop shuts the server down; with the server not bound yet, there
was none to shut down, and the process stayed up, failed, answering 503,
never exiting 70. So `ingest` binds its server first, then starts the
writer, then posts. Options were a fail-stop that handles a missing server
by exiting on its own (a second exit path, which would skip answering
what waits and joining the handlers) or this, one order. Connections that
arrive between the bind and `serve_forever` wait in the listen backlog.

### Live equals restart

Compaction's time-lapse tests compare the live store with a store
restarted at the same moment, at every checkpoint. They found three places
where the live store answered what a restart wouldn't (an idle tenant's
samples past the TTL, a disk-limit deletion's samples left in memory, and
`durable_lsn` after a roll). All three were fixed; the rule and the fixes
are ADR 0029's amendment.

### Rust: what keeps and what changes

The `.col` bytes are a contract between the two implementations (ADR
0036): the Rust port reads Python's `.col` files and writes ones Python
reads, with its own physical hash in its own fact. What changes is inside
the process (ADR 0036's amendment: data-oriented design):

- the series registry and check state become struct-of-arrays (ECS-style)
  rather than a dict of objects per series;
- the canonical checks are explicit rules instead of a re-encode;
- `expand` streams instead of holding the segment whole;
- the child process becomes a thread, the protocol unchanged.

## Measurements

### Bytes per sample: node_exporter through Prometheus (container test)

`tests/containers/test_compacted_size.py`: a real Prometheus (v3.17.0)
scrapes a real node_exporter (v1.13.1, 641 series of the Podman VM's
Linux host, counters and gauges as a machine has them) every second and
remote writes to gregoreo, which compacts in the background as `ingest`
does. For each `.col`, the test prints the `.seg` it replaced and itself:
the same segment in both forms. The `.seg`'s bytes are `end - start`; the
`.col`'s are its file size; both whole files, head and snapshot included.
Podman 5.5.2 on an Apple M3 Pro, macOS 26.6.2, 2026-12-12 (Linux in
Podman's VM; bytes per sample are a count and hold on any host).

| segment_size | samples per series per segment | `.seg` B/sample | `.col` B/sample | ratio |
|---|---|---|---|---|
| 1 MiB (2 segments, 82,048 samples) | 62 to 66 | 26.00 | 2.428 | 10.7 |
| 8 MiB (3 segments, 1,003,165 samples) | 519 to 523 | 25.11 | **1.135** | **22.1** |

Where a `.col`'s bytes go (`python -m bench compaction`, the same
segments rebuilt): at 8 MiB, the blocks take 1.05 to 1.12 bytes per
sample (352 to 374 KB of a 371 to 392 KB file); the streams (definitions,
the record frame, the index) 8 to 18 KB, the first segment's largest
because it holds all 641 definitions; the head with its snapshot 10.7 KB.
At 1 MiB the blocks alone are 1.94 to 2.04 bytes a sample: a block of 64
samples pays zstd's frame and the first, undeltaed timestamp and value
over few samples, and the head and streams are about a fifth of the file.

- **Bytes per sample fall as samples per series per block grow.** At the
  default 64 MiB a series has about 4,000 samples per segment, one block
  (`MAX_BLOCK_SAMPLES` = 4096) each, so the default should land at or
  below the 8 MiB figure. Not measured here at 64 MiB (a segment takes
  about 70 minutes to fill at this rate, and the first `.col` needs
  three); the corpus replay below measured segments sized for one full
  block per series (4,088 samples a series): 0.947 at 1 s.
- **Within the 1 to 2 bytes per sample set as compaction's target**,
  losslessly, NaN payloads included. That target came from the figures
  Prometheus and VictoriaMetrics publish for their own workloads; on the
  same samples, VictoriaMetrics stores less than half of gregoreo's bytes,
  and gives 1.5 to 1.6% of all the values back changed (below).
- **The all-raw value mode isn't needed here.** For every block of the
  8 MiB run, an all-raw encoding (8 bytes a value, the same timestamps,
  zstd) would be smaller for 317 of 1,923 blocks and save 0.7% of the
  block bytes in all (1.557 bytes a sample overall with all-raw for every
  block, against 1.055 as actually encoded). No value needed the raw
  fallback, the median mantissa has one digit, and 1.6% of values have 15
  digits or more. The 1 MiB run says the same (0.6%).
- **One run of each size, one host.** The ratio depends on the data:
  full-precision gauges compress less than counters (see the codec's weak
  spot above).

### Bytes per sample against VictoriaMetrics, on the same samples (corpus replay)

ADR [0041](0041-codec-corpus.md): two committed node_exporter corpora
(641 series; 15 s and 1 s scrapes) replayed into gregoreo, once per
segment size, and into VictoriaMetrics v1.158.0, the same samples on both
sides. gregoreo's figures are over the full segments (every one but the
last, which the corpus' end cuts short), each over its own samples;
VictoriaMetrics' over the samples sent. `.col` is the whole files;
"blocks" includes each block's 12-byte head. The 4,088 row is segments
sized for one full block per series (65,638,400 bytes), not the default
64 MiB: a real 64 MiB segment at 641 series gives about 4,180 samples a
series, so a second, small block per series, roughly 1.5% more bytes per
sample (estimated, not run). An ARM64 laptop (Apple Silicon) running the
containers in a Podman VM, 2026-12-13; raw reports under
[docs/bench/codec-corpus/2026-12-13/](../bench/codec-corpus/2026-12-13/).

| samples per series per segment (full segments) | 15 s: blocks | 15 s: `.col` | 1 s: blocks | 1 s: `.col` |
|---|---|---|---|---|
| 26.0 | 3.030 | 5.254 | 2.937 | 5.195 |
| 63.9 | 2.074 | 2.867 | 2.011 | 2.809 |
| 511.5 | 1.218 | 1.306 | 1.140 | 1.228 |
| 4,088 | 1.043 | **1.050** | 0.940 | **0.947** |
| VictoriaMetrics storage (with indexdb) | | **0.459** (0.495) | | **0.407** (0.425) |

- **At full blocks, gregoreo stores about 2.3 times VictoriaMetrics'
  bytes** (2.1 to 2.2 times its storage with indexdb), **lossless against
  lossy**: every sample was read back from VictoriaMetrics and compared
  bitwise. Outside the wall-clock series the corpora's anonymization
  shifted, 43,660 of 2,692,200 samples (1.62% of all) at 15 s and 43,232
  of 2,881,936 (1.50%) at 1 s came back changed, by at most about one part
  in 10^12: values one ulp off a short decimal came back as that decimal,
  and 13-to-17-digit values (scheduler seconds, a clock ratio) changed
  from about their 12th or 13th digit. Two still-shifted series add 6,377 and
  6,763, counted apart; the repaired `process_start_time_seconds` comes
  back bit for bit (ADR 0041). gregoreo's `.col` gives back every bit. The
  ratio holds with that qualifier only.
- **Why VictoriaMetrics is smaller is not measured.** The codec, not the
  `.col`'s overhead, makes the difference (the blocks alone are 1.043 and
  0.940); splitting timestamp bytes from value bytes on each side would
  tell which part, and how much the rounding buys.
- **Per-block overhead dominates below a few hundred samples per series
  per segment.** At 512 the blocks cost 17% (15 s) and 21% (1 s) more than
  full ones; at 64 twice, at 26 three times (the first, undeltaed timestamp
  and value, the block head and a zstd frame, over few samples), and the
  whole `.col` adds its per-segment head, streams and index: 0.09 B/sample
  at 512, 0.8 at 64, 2.2 to 2.3 at 26. Projected from these 641 series in
  smaller segments, a proxy, not measured on such a tenant: one with
  40,000 to 100,000 series in a 64 MiB segment would pay 2.0 to 2.9 times
  the full-block bytes in blocks alone (15 s; 2.1 to 3.1 at 1 s), 2.7 to
  5.0 times in the whole `.col` (3.0 to 5.5 at 1 s). VictoriaMetrics was
  not run at short blocks; it merges parts across time, so its blocks are
  not bounded by a segment.
- Both are inputs to the next decision (a format version 2 codec, or
  merging `.col` files across segments into longer blocks), not part of
  this ADR. Every row, the read-back and the replay's limits: ADR 0041,
  "Measurements".

### The writer's fsyncs per roll

`python -m bench compaction DATA --target 65536 --target 16384 --target 4096`
over the 8 MiB run's four closed segments: each `.col` built with that
`COL_RECORD_TARGET`, then its records appended to a new file on a
`DiskMedium` on the same disk, each append written, checked and synced,
as `TenantLog.write_compaction` does on the writer thread. Same machine
(APFS on the internal SSD, `F_FULLFSYNC`). The commit's fact, its audit
record and the `.seg`'s unlink add a fixed few syncs, not measured here.

**The measurement that holds (Linux, 2026-12-20).** gregoreo runs on
Linux only (ADR 0052), so the count was taken again in the Linux
container (Linux 6.12 aarch64, overlay fs, `fdatasync`): the
node_exporter corpus `bench/corpus/node-1s.jsonl.zst` replayed by
`append_batch` into 8 MiB segments, then `python -m bench compaction`
over the 8 closed segments at the default 64 KiB. **13 to 15 syncs per
roll** (= `.col` records; `.col` 370 to 441 KB; COL_BLOCK records 6 to 7,
mean 57 to 62 KB): the same count as on macOS. The count transfers;
the milliseconds stay internal (ADR 0046) and are not given.

The first run, on macOS before ADR 0052, kept as history with its
platform named:

| `COL_RECORD_TARGET` | fsyncs per roll (= `.col` records) | sync time per roll | per fsync | COL_BLOCK record, mean (what a block read reads) |
|---|---|---|---|---|
| 64 KiB | 13 to 14 | 33 to 41 ms | 2.4 to 3.0 ms | 59 to 62 KB |
| 16 KiB | 29 to 32 | 76 to 86 ms | 2.6 to 2.7 ms | 15 to 16 KB |
| 4 KiB | 106 to 113 | 290 to 324 ms | 2.7 to 2.9 ms | 3.6 KB |

- **An fsync costs about the same whatever its size** (on macOS: 2.4 to
  3.0 ms, `F_FULLFSYNC` flushing the drive's cache), so the writer's time per
  roll is the number of records, and that is the `.col`'s size divided by
  the target. A smaller target buys a smaller read per block at a linear
  cost in fsyncs; the file barely changes (0.1% larger at 16 KiB, 0.5% at
  4 KiB).
- **Spread over slices.** A slice is 256 KiB, four 64 KiB records, so a
  batch waits behind at most about 12 ms of fsyncs, and only while a
  compaction is being written.
- **At the 64 MiB default, extrapolated, not measured:** about 3.0 MB of
  `.col` per segment at this data's ~1.1 bytes a sample, so about 46
  records and some 120 ms of fsyncs per roll on that macOS machine, in about 12
  slices. A roll at 64 MiB comes every 70 minutes at node_exporter's rate
  here.
- **Why 64 KiB was chosen for the format.** It is the WAL's own cap, the
  read it costs (one record, at most 64 KiB) is what a dashboard query
  pays per block anyway, and the writer's cost is 13 to 15 syncs per
  roll at 8 MiB segments, spread out. Fixed in format version 1: another value is a new
  format version or a migration ("Packed records"). The unsynced-append
  capability stays deferred: at this cost it would save little, and it
  would be a new medium capability.

### Deleting a compacted segment

`TenantLog.delete_segment` of the oldest segment, timed alone, on a
`MemoryMedium` (no disk in it: the cost is the writer thread's CPU). An
8 MiB segment of 640 synthetic series, 334,720 samples (round values at
15 s, one batch per scrape), compacted, then deleted; three runs each,
median, on an M3 Pro, 2026-12-12 (a script outside the repo, reproducible
from this description):

| form deleted | what the delete reads | time |
|---|---|---|
| `.col`, before (`expand`) | every block decoded, every record rebuilt | 1.66 s |
| `.col`, after (`skim`) | index, `COL_RECORDS`, `COL_FRAME`, physical hash | 0.12 s |
| `.seg` | every record decoded | 0.31 s |

- **Fourteen times less writer time per deleted `.col`**, and less than a
  `.seg`'s: the frame walk counts a sample's 25 bytes without decoding
  them. What is left is reading the file (its CRCs and the physical hash,
  in C) and the frame walk, a Python loop over every sample's code; the
  Rust port makes that a scan.
- **At the 64 MiB default, extrapolated, not measured:** about eight times
  this, some 1 s per deletion against some 13 s with `expand`.

## Consequences

- **Disk.** Every closed segment but the newest takes about a
  twenty-second of its WAL size with 8 MiB segments of real node_exporter
  data (1.135 against 25.1 bytes a sample), a tenth with 1 MiB ones, and
  the format is the one cold storage will upload.
- **The data directory gains `wal/<start:020d>.col`**, a format of its own
  (version 1), changed only with a migration or a version both
  implementations read. `COL_RECORD_TARGET` is part of it: changing the
  64 KiB is a format change, not a setting.
- **The writer pays one fsync per `.col` record**, spread over slices
  between batches: 13 to 14 fsyncs, 33 to 41 ms, per 8 MiB segment
  (above).
- **Retention's deletion of a `.col` reads it whole but decodes no block**:
  0.12 s on the writer thread for an 8 MiB segment, where `expand` took
  1.66 s ("Retention deletes a `.col` without decoding a block"). A block
  forged past the physical hash in a segment being deleted goes unseen.
- **A disk limit counts a `.col` being written.** From its first record,
  beside the `.seg` it will replace: for the length of a job, a segment
  takes up to both, so a roll in the middle of a job may delete one
  segment more than it would otherwise (docs/gotchas.md).
- **`expand` holds a whole segment in memory**: a few hundred MB at peak
  for a 64 MiB segment, at recovery and in the builder. Accepted (ADR
  0022); streaming is a later optimization.
- **The first build of each pool spawns its child from the writer
  thread**: a spawn of a fresh Python interpreter, about 1.5 ms measured,
  once per pool (the first job, and after a timeout or a broken pool).
- **A start decodes every `.col`.** Slower starts, accepted.
- **`ingest` runs a second Python process** from its first compaction on;
  it exits with `ingest`, a `kill -9` included (it waits on its parent).
- **Checks warm up from the hot tail only**, for every store with more
  than two segments (above, and docs/gotchas.md).
- **A stuck segment holds back the whole backlog**, visible only in the
  log's WARNINGs until a `compaction_stuck` problem fact exists.
- **Not yet:** cold storage and the hash-chain anchor against retention
  (the next project), the query process, a faster start that trusts the
  header, and a per-block all-raw value mode if real data needs it.

## Amendment (2026-12-12): local recovery, and what a range read checks

ADR [0042](0042-local-recovery.md).

**A start expands no `.col`.** "Recovery: the fact decides, after the whole
log is read" above, and the consequence "a start decodes every `.col`",
now describe the full read only (`TenantLog(full_read=True)`, the tests'
oracle, and `gregoreo verify`'s read). A local start reads the hot tail,
which is never compacted, and checks every older segment against the
manifest in the active segment's snapshot by name, form and size. An
unread `.col` is trusted to be the one its `SegmentCompacted` (or the
manifest entry standing for it) names; a `.col` no fact names is refused,
as before. Its physical hash and the chain through it are checked by
`verify`, and its frames, CRCs and header by its first reader. Start time
no longer includes expanding every `.col`: "a faster start that trusts the
header" under "Not yet" is done another way: the history is not read at
all, only its names and sizes checked. A `.col` beside a `.seg` (a crash
inside a commit) is still read whole and compared, as before. The
hash-chain anchor against retention under "Not yet" is the manifest (ADR
0042).

**`SegmentCompacted` carries the size.** Its payload is `START | END |
SIZE` plus the physical hash: the sealed `.col`'s bytes, which `append`
checks against the sealed file, so the manifest knows a `.col`'s size
without opening it. A log with the old payload is refused by its length
(exit 65).

**The seal holds the `.col` to the segment the manifest lists.** A local
start never reads a `.seg` older than the hot tail, so the builder's child
is often its first reader, and a same-size replacement whose frames all
read (another history's segment) built a `.col` that the seal took: its
end hashed what the log wrote, and the builder agreed. The commit then made
it the segment's only copy and deleted the `.seg`. The seal now also
compares the chain hash in the `.col`'s header with the manifest entry's:
another segment's is a `CompactionFailed`, so the job is aborted and the
`.seg` stays, for `verify` to name.

**Retention's delete no longer feeds memory.** "Retention deletes a `.col`
without decoding a block" above gave the delete two jobs: each series'
newest time ("the store trims memory by it") and the catalog check. The
first is gone: the deletion's `RetentionForced` trims memory by LSN on
dispatch (ADR 0042, eviction by position), and `skim` returns the events
other than samples alone (`Skimmed.newest` is removed). The forged-index
argument there ("would trim a series' samples in memory by a wrong time
until the next start, which expands every `.col`") no longer applies: the
index trims nothing, and no start expands the file. A segment a start
never read is deleted by its fact without being read at all; `skim` runs
only on a `.col` this process read. So "bit rot still stops the deletion
(the store fail-stops, and a restart refuses the log, as before)" holds
now only in part: bit rot in a segment the start never read stops
nothing, the segment is deleted unread; in one this process read, the
store still fail-stops, but the restart completes the deletion by its
durable fact without reading the segment, and refuses nothing.

**What a range read checks: the record frames, the entry is one of its
blocks.** A bug found on this branch, present on master since compaction
was merged: `select` read the block an index entry names with
`read_block`, which checks that block's head and bounds, and never looked
at the rest of its record. So a `COL_BLOCK` record with bytes past its
last block (resealed: the physical hash is unkeyed) gave a range read a
whole first block that `expand` refused ("a block runs past its record"),
and an entry naming bytes inside a block that happen to decode as a block
of their own was read as one. Hypothesis found it
(`test_a_damaged_col_reads_selectively_exactly_or_is_corruption`); the
input is pinned as an `@example` on
`test_any_col_records_read_selectively_exactly_or_are_corruption`.

- **The rule.** Each record a range read decodes from is framed with the
  same `_framed_blocks` `expand` uses (blocks head to head that fill it
  exactly), and every entry it reads, `(within, length)`, must be one of
  those blocks; otherwise `WalCorrupted`. So whatever a range read returns
  is correct data: a block of the file as `expand` reads it, decoded and
  held to its entry.
- **What it is not.** A successful range read is no proof the file is
  whole. Damage elsewhere passes it: a sibling block of the same record
  whose zstd doesn't decode, blocks out of series order, a wrong value
  range, the packing rule, records the read never touches, and omissions
  (above). Those are found by the full read, `gregoreo verify`. Sibling
  blocks are not decoded because that is the cost the index exists to
  save.
- **The cost.** The framing walks the record's 12-byte block heads, no
  zstd, once per record read. A few microseconds for a record of a few
  long blocks (busy series); in the worst case, one block wanted from a
  64 KiB record of 1,722 one-sample blocks (3,500 series of one sample
  each), about 335 µs against about 9 µs to decode the block: some 35
  times one block's decode.
- **Options** were checking nothing more (a range read could return bytes
  that are no block of the file), decoding every block of the record (all
  its zstd to return one block), framing only up to the entry (blind to
  the bytes past the last block, which is what the bug was), caching the
  framing per record (read-path state), or walking the heads (chosen).

## Amendment (2026-12-22): one thread and a state machine

`ingest` has one thread (ADR [0072](0072-ingest-has-one-thread.md)). The protocol stays:
build in a child, write in slices, commit by a fact, then delete the `.seg`.
What moves it is new:

- **The loop, not posted items.** `Compactor` is a state machine (`IDLE`,
  `BUILDING`, `WRITING`), and `ingest`'s loop calls its `step()` between two
  requests, with traffic or without. So a backlog the last run left starts
  by itself, and a failed build is tried again after its delay in an idle
  store.
- **A plain child per build, not a pool.** It writes its build to standard
  output as framed bytes. Where this ADR says "the writer thread" writes or
  deletes, read `ingest`'s one thread: the costs are the same.
- **The child asks the kernel to die with its parent**
  (`PR_SET_PDEATHSIG`); no thread of it waits on the parent.
- **No order of starts.** `ingest` binds, then enters the loop. A failure in
  any step is a log failure and exits with 70 at once.

The states and transitions are in
[compaction.md](../../gregoreo/compact/docs/compaction.md#the-compactors-states).

## Amended 2026-12-27: checks do not warm up

"The hot tail" above holds for plain projections alone. A check is given only what was written after its
definition (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)), whichever segment that is in, so what it decides does not depend on where
segments rolled. A check with no section in the newest snapshot, in force there and not quarantined, is
damage and no longer a reason to warm up. The hot tail stays what a start replays.
