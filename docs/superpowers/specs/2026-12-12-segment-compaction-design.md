# Compacted segments: closed history in a columnar form for dashboards

Built on 2026-12-12; the decisions, as built and measured, are recorded in
[ADR 0040](../../adr/0040-compacted-segments.md), which is the reference from
here on.

Status: draft, revisited 2026-12-12 against the disk medium (ADR 0039,
merged in PR #9). Segments live in `wal/` on a `DiskMedium`, `serve` is
`python -m gregoreo serve`. The revisit changed one thing, decided with
the user: the compacted segment is a record file the writer appends,
not a blob a child writes and renames (see "Decided with the user").

## Why

A closed segment holds its samples as WAL records: about 25 bytes per
sample, with series interleaved in arrival order. Disk is the cost the
user cares about now, and cold storage comes next (it moves closed
segments to object storage). So the format written here is the one kept
there for years.

The user's framing (2026-12-12):

- **Historical segments are for dashboards.** Checks work on fresh data.
  The query process (ADR 0032, not built yet) will read history, and
  needs selective reads: a short query must not decode a whole segment.
- **Checks and warm-up read the hot tail.** The hot tail is the active
  segment plus the newest closed one, both as plain WAL.

Prometheus and VictoriaMetrics store about 1 to 2 bytes per sample by
going columnar per series and encoding time and value specially. That is
the target.

## Goals

1. **Each closed segment except the newest becomes a compacted segment.**
   It is columnar per series, with a time index and per-series statistics,
   so dashboards can read selectively.
2. **The compaction is lossless.** The segment's logical records (every
   record, facts included, with its LSN and its bytes) can be rebuilt
   exactly from the compacted form. The WAL stays the source of truth,
   and the hash chain (ADR 0027) stays verifiable.
3. **Alert latency is unaffected.** Building a compacted segment never
   runs on the writer thread.
4. **No new failure modes.** Compaction can crash at any point and still
   leave exactly one valid representation. A recovery refusal leaves the
   medium as found (ADR 0024, ADR 0038).

## Non-goals

- **Cold storage, and the hash-chain anchor against retention.** Both are
  the next project. This one only makes the format cold storage will
  upload.
- **The query process and PromQL.** This project offers a read API over
  compacted segments (series and time range in, samples out) that tests
  use now and the query process will use later. It builds no HTTP
  queries.
- **Compacting the active segment or the newest closed one.**
- **Downsampling or any lossy encoding.**
- **Optimizing Python** (ADR 0022). The format is chosen to be simple to
  get right, and simple to port to Rust 1:1 (ADR 0036). Speed comes with
  Rust.

## Anti-goals

- **A second source of truth.** A compacted segment is the same segment
  in another form, never something the WAL doesn't have.
- **A silent change of bits.** Every float comes back bit for bit,
  including a NaN's payload (Prometheus staleness markers), ±Inf and -0.0.
- **A writer stall.** If a compaction makes alerts late, it has failed,
  even when it works.
- **A second writer on the medium.** Only the writer thread changes
  segment files.

## Decided with the user

- **Option B: a columnar block per series with a time index**, not
  whole-segment or block-wise zstd over WAL records. The reason: cold
  storage and dashboards both need selective reads, and doing the format
  twice costs more.
- **A hot tail.** The newest closed segment stays as WAL. A segment is
  compacted once it becomes the second newest, that is, at the next roll.
  Checks and warm-up read only the hot tail. ADR 0029 already keeps the
  newest closed segment for warm-up, so warm-up loses nothing it was
  promised.
- **Encoding in the VictoriaMetrics style (option 2).** Its parts:
  - Floats are turned into decimals (an integer mantissa and an exponent)
    wherever that converts back bit for bit. A float that doesn't is
    stored raw, behind a flag.
  - Then deltas (delta-of-delta for timestamps), zigzag, and byte-aligned
    varints.
  - Then zstd (`compression.zstd`, stdlib, Python 3.14).

  Rejected:
  - **Gorilla**: bit-level packing is slow and error-prone in Python, and
    zstd adds little on top of it.
  - **OpenZL**: a young C library with no stdlib binding. It would be a
    native dependency, and its format an external contract for data kept
    for years. It can be measured later.
- **Who builds and who commits.** `serve` spawns a child process that
  builds the compacted file and verifies it. The writer thread commits
  it. Why:
  - The child has its own interpreter, so it doesn't compete for the GIL
    and the writer thread is never slowed.
  - It is nothing new to deploy.
  - A crashed or hung child doesn't take `serve` down.
  - Only the writer thread changes the medium.
  - In Rust the child becomes a thread, and the protocol stays the same.
  - A separate compactor or cold-storage uploader process can later take
    the child's place without changing the format or the protocol.

  Rejected:
  - **On the writer thread at the roll**: seconds of stalled ingestion and
    checks.
  - **A background thread in `serve`**: GIL contention, the same reason
    ADR 0032 gives.
  - **A separate process that commits on its own**: a second writer on the
    medium.
- **The compacted file replaces the WAL segment file.** It is the same
  segment in another form, not an extra stateful file. A file still being
  written sits next to the `.seg` until commit, and recovery cleans it
  up. The user accepted this as within "one WAL plus derived files" (ADR
  0018; memory: single WAL file). (The single-file mode itself is
  removed, ADR 0039; "one WAL" now means the segments in `wal/`.)
- **The compacted segment is a record file, appended by the writer**
  (decided 2026-12-12, after the revisit against the disk medium). The
  medium, in memory and on disk, knows only record files: `open`,
  `append`, `read` from an offset, `delete`. It has no rename and no blob,
  and `FileOps`, `CachingOps` and the system-call sweep model neither. So:
  - The `.col` file is a sequence of WAL records (each with its CRC):
    header, snapshot, one record per series block, the non-sample
    records, the record frame, the index, and a `COL_END` record carrying
    the physical hash. It is complete once `COL_END` is durable, the same
    rule as a catalog generation's `CATALOG_END` (ADR 0030). A `.col`
    without it is unfinished work, deleted by `finish_recovery`.
  - The child process does the CPU work (reading the closed segment,
    encoding, zstd, the lossless check) and sends the finished records
    back over a pipe. The writer thread appends them to the `.col`
    between batches, in bounded slices, syncs it once, then commits.
  - Why: no new medium capability and no new system calls, so the
    existing sweeps and `MemoryMedium` cover the whole protocol; only the
    writer thread ever changes the medium; selective reads stay (a block
    is read from its offset in the index) and each block gets its own CRC
    for free; and object storage, where cold storage puts these files,
    has no atomic rename either, which "complete once its END is durable"
    doesn't need.
  - Costs: one fsync on the writer thread per `.col` record, because
    every append on a medium is synced: about the `.col`'s size / 64 KiB
    per segment (some 50 for a 3 MiB `.col`), spread over the slices
    between batches. Not "one more fsync per roll", as this said first:
    with one record per block that would have been one fsync per series
    (ADR 0040, "Packed records, because every append is synced"). Blocks are therefore packed several to a record up to
    `COL_RECORD_TARGET` (64 KiB), and the streams fill their records the
    same way; record framing is about 13 bytes per record, not per block.
  - Rejected: **a blob plus a temporary file and a rename** (what this
    draft said: a new medium capability in both media, rename in
    `FileOps` and in the sweep, and a different commit again for cold
    storage); **the child writing the file itself** (it bypasses the
    medium, can't run against `MemoryMedium`, and is a second writer in
    the data directory, which `flock` exists to prevent).

## Design

Calls marked *(my call)* were settled without the user and are listed
for review.

### The compacted segment

One file per segment, replacing `wal/<start>.seg` with
`wal/<start>.col` *(my call; naming left to the builder if a better one
fits)*. It is a record file (decided above): each part below is one or
more WAL records, and offsets are the record file's own (its base is 0,
like a catalog generation's: `base_of` gives a base only to `.seg`
names). The logical LSNs of the segment are stored inside it. It holds,
in this order:

1. **A header.** It holds the log id, the segment's start LSN and end
   LSN, its `PREV_HASH` and its own chain hash (both over the logical
   records, exactly as for the WAL segment it replaces), and a format
   version.
2. **The segment's snapshot,** as the WAL segment holds it (the
   SNAPSHOT/SNAPSHOT_END stream). It is small and already a format of its
   own.
3. **The series blocks.** For each series id with samples in the
   segment, there is a block of its samples. Inside a block:
   - **Timestamps:** the first one, then delta-of-delta, zigzag and varint.
   - **Values:** decimal where it converts back bit for bit. A raw float
     where it doesn't, with a per-value or per-run flag *(layout left to
     the builder)*.
   - **The LSN of each sample,** needed to rebuild the records. These are
     encoded as deltas as well.

   Each block is compressed with zstd on its own, so a reader decodes only
   the series it asks for. Blocks are packed several to a `COL_BLOCK`
   record, greedily in order, up to `COL_RECORD_TARGET` (64 KiB; ADR
   0040): the record is the unit of integrity (its CRC) and of sync, the
   block the unit of encoding. The index locates a block by its record's
   offset and its place within the record, so a selective read reads one
   record and decodes one block, without its neighbours.
4. **The non-sample records.** These are every record that isn't a
   sample: definitions, facts, deliveries, configs and so on. They are
   kept as their WAL payloads with their LSNs. They are few, and stored
   as one zstd frame.
5. **The record frame.** This is how the logical records were grouped
   (group commit, ADR 0013: one record per batch). It gives, for each
   WAL record, its LSN and which entries it held, so that each record's
   exact bytes and CRC can be rebuilt. Encoded compactly *(layout left to
   the builder)*.
6. **An index.** It holds, per series, the block's offset and length, the
   minimum and maximum timestamp, the sample count, and the minimum and
   maximum value *(my call: statistics a query planner can use, cheap to
   keep)*. It also records the segment's own time range.
7. **`COL_END`.** The last record. It holds the index record's offset and
   the physical artifact hash: a hash over every record before it, as
   written (separate from the chain hash). Cold storage verifies uploads
   and downloads with it. The file is complete once this record is
   durable.

A reader finds `COL_END` (the file's last record), reads the index at
the offset it gives, and decodes only the blocks it needs. *(How the last
record is found cheaply, by scanning or by a fixed-size `COL_END` read
from the file's end, is left to the builder; the medium's `read(start)`
reads from an offset, and `size` gives the end.)*

### Lossless, proven by the builder

The child process builds the compacted file. Then, before handing it
over, it rebuilds every logical record from it and compares them with
the WAL segment's records byte for byte. It also checks that the chain
hash and the physical hash both match. A file that fails this check is
deleted and reported, and the WAL segment stays.

### The protocol: build, verify, commit

1. **Trigger.** At a roll, the writer thread notes the segment that has
   just become second newest. One compaction runs at a time.
2. **Build, in the child.** The writer thread hands the job to the child
   process. The child reads the closed WAL segment, which is immutable,
   by path (see "Settled after the revisit's builder check"), encodes it, rebuilds every logical record from the encoding
   and compares them byte for byte (below), and sends the finished
   records and the physical hash back over a pipe.
3. **Write, on the writer thread, between batches.** The writer appends
   the records to `wal/<start>.col` in bounded slices (a few hundred KiB
   per gap between batches, *size left to the builder*), so no batch
   waits behind a whole segment's worth of writes. The last record is
   `COL_END`. Then one sync.
4. **Commit, on the writer thread, between batches,** after the sync:
   - append the fact `SegmentCompacted(start, physical_hash)` to the WAL
     and sync it *(my call: a fact, so recovery knows which form holds
     and the audit can say when)*;
   - delete the `.seg`.

   The spec fixes the invariant: the old form lives until the new one is
   complete, durable and committed, and every crash point leaves exactly
   one representation that recovery accepts. With a record file the order
   falls out of it: `.col` complete and synced, then the fact, then the
   delete.
5. **Failure.** A child that crashes, hangs past a timeout, or reports a
   failed check leaves the WAL segment as it is, and a partly written
   `.col` is deleted by the writer (or by the next recovery). `serve`
   logs it and tries again later (at the next roll, or after a delay). It
   is never a fail-stop: the WAL segment is still valid. A failure of the
   writer's own appends or sync to the `.col` is a log failure like any
   other (fail-stop, exit 70, ADR 0039): it is the same disk.

### Recovery

- **Both forms are valid.** Recovery accepts a segment as `.seg` or as
  `.col`.
- **Reading a `.col`.** For a `.col`, it reads the logical records through
  the decoder, checks the chain as today, and checks the physical hash.
- **A `.col` without `COL_END` is leftover work.** It is deleted in
  `finish_recovery` (ADR 0038), never before the last possible refusal,
  as a partial catalog generation is. Like one, it is checked for its
  log id first: a `.col` of another log is refused, never deleted.
- **Names.** `TenantLog`'s name set (and so `DiskMedium.names()`, which
  lists only names `TenantLog` could write) gains `wal/<start:020d>.col`.
  Everything else stays ignored and never deleted (ADR 0039).
- **A `.seg` and a `.col` for the same segment** after a crash in the
  commit step are resolved by the fact. If `SegmentCompacted` is durable,
  the `.col` holds and the `.seg` goes. If not, the `.seg` holds and the
  `.col` goes (complete or not). Again, this happens in
  `finish_recovery`. If the fact exists and the `.col` is missing,
  incomplete or doesn't verify, recovery refuses (`WalCorrupted`, exit 65,
  ADR 0039).
- **Syncs.** Recovery syncs a non-strict file it has read (ADR 0039, the
  `recover()` fix). A `.col` is read strict once complete, like a closed
  segment: no sync per start.
- **A slower start, accepted.** Recovery reads every retained segment
  today (the chain check, the catalog, and the pre-pass for quarantine
  facts), so a start now decodes compacted segments. The user accepts a
  slow start (memory: cold storage). Making it cheaper is left for
  later, for example by trusting the chain hash in the header without
  decoding every block.

### Everything else that reads segments

- **Warm-up and replay of the hot tail:** unchanged. They only read
  `.seg`.
- **Retention:** deletes `.col` files the same way it deletes `.seg`
  files today (whole segments, by newest timestamp). The newest timestamp
  comes from the index.
- **Dropping series (ADR 0030):** dropped series stay in compacted blocks
  until their segment is deleted, just as they stay in WAL segments
  today. Reads filter them out through the catalog.
- **The audit:** unchanged. `SegmentCompacted` is a domain fact, so it
  gets an audit kind: every fact is audited unless it is data (ADR 0031).

### The read API

`read_series(series_ids, start_ts, end_ts) -> Iterator[(series_id, timestamp, value)]`
over the retained segments, whatever form each is in. It uses the index
to skip blocks and segments outside the range, and reads `.seg` segments
by scanning. Tests use it now, and the query process will use it later.
*(The exact signature is left to the builder.)*

As built (ADR 0040, "The read API"):

- `TenantLog.read_series(series_ids: Collection[int], start_ts: int,
  end_ts: int) -> Iterator[tuple[int, int, float]]`: `(series_id,
  timestamp, value)` with `start_ts <= timestamp < end_ts`; segments
  oldest first, within a segment by series id, each series in time order.
  Lazy, so not to be held across a write. No clock: what is stored.
- `TimeSeriesStore.read_series(matcher: Mapping[str, str], start_ts: int,
  end_ts: int) -> list[tuple[SeriesId, Labels, Sample]]`: live series
  matching the labels, dropped ones left out, the TTL applied at read
  time ("live equals restart", ADR 0029's amendment). A list, whole when
  it returns.
- A `.col` is read from its end (`COL_END`, then its index); the index
  order is checked. `.seg` segments are scanned: the hot tail, plus any
  backlog the builder hasn't reached, which can be more than two segments
  under head-of-line blocking or with no compactor.

## Testing (ADR 0024)

- **Coverage.** 100% branch coverage, with and without the fuzz file.
- **Encoders.** Every encoder has a decoder fuzzed with Hypothesis.
  Arbitrary bytes either decode to something that re-encodes to the same
  bytes, or raise `WalCorrupted`.
- **Lossless round trip as a property.** For any sequence of records the
  store can write, rebuilding from the compacted form gives the same
  records byte for byte. The generated floats cover NaN payloads, ±Inf,
  -0.0, subnormals and decimals at the edge of exactness.
- **Crash sweeps.** `for_each_failure` (over `MemoryMedium`) and the
  system-call sweep `for_each_syscall_failure` (over `CachingOps`,
  including its two-phase variant with the cut inside the restart) run
  over the `.col` appends, its sync, the fact and the delete. Every crash
  point recovers to exactly one valid form of the segment, with the same
  records. No new system call exists to model: that is the point of the
  record-file form.
- **Process tests.** The kill -9 test (`tests/test_kill9.py`) runs with a
  segment size small enough that compactions happen while it kills, and
  its acknowledgement rule (`tests/kill_rule.py`) still holds. The LazyFS
  run does the same, on Linux.
- **Refusal tests.** Each new refusal has a test, and each leaves the
  medium unchanged: a `.col` whose physical hash is wrong, a broken index,
  a `SegmentCompacted` with no file, and a chain hash that doesn't match.
- **Equivalence.** The retention and snapshot machines gain a "compact"
  step. A store whose old segments are compacted agrees with one that
  keeps them as WAL: the same reads, the same recovery, the same audit.
- **Read API.** A differential test of `read_series` over compacted
  segments against a scan of the same segments as WAL.
- **No writer stall.** A test where the child process blocks or dies
  shows that `append_batch` still answers, and that the segment stays WAL
  and is compacted again later.
- **Real data.** The container tests run Prometheus and `node_exporter`
  through remote write. Bytes per sample are reported in ADR 0014's
  benchmark section, but no number is asserted.

## Documentation

- **A new ADR, "compacted segments".** It records the options above, the
  measured bytes per sample, and how it refines ADR 0025, 0027, 0029 and
  0032.
- **README.**
- **`docs/event-storming.md`** and the Miro board: the roll, the
  child-process build, the commit and `SegmentCompacted`.

## Settled after the builder check *(my calls)*

- **Canonical bytes are the uncompressed column streams.** zstd output is
  not canonical: it varies with the level, the frame flags and the libzstd
  version, and a Rust crate won't reproduce Python's frames. So:
  - The fuzz property "re-encodes to the same bytes" holds for the streams
    inside the frames.
  - The physical hash is integrity of the file as written. It is not
    reproducible from the logical records, and does not need to be. A file
    written by Rust has its own hash, carried in its own
    `SegmentCompacted`.
  - The chain hash, over logical records, is what stays reproducible.
- **Checks read only the hot tail; recovery reads everything.** Check
  warm-up (a new identity, a subscribe, a check without a snapshot
  section) reads only the hot tail, as the user decided. This narrows ADR
  0029's "warms up from what is retained", and the new ADR records it.
  Recovery still reads every retained segment for the series registry, the
  chain check, the HA leaders and the quarantine pre-pass. It decodes
  `.col` without the caller noticing.
- **Equivalence with an uncompacted store.** The reference store gets the
  same `SegmentCompacted` facts through a test hook that commits the fact
  but keeps the WAL form. LSNs and audits then line up, and the machine
  compares reads, recovered state and decisions.
- **Readers in another process.** The query process doesn't exist yet, so
  the read API runs in-process for now. A consistent view for an outside
  reader during a commit or a retention delete is the query process's
  design problem. The commit order chosen here must not rule it out: the
  `.seg` is deleted last.

## Settled after the revisit's builder check *(my calls, 2026-12-12)*

- **"Hot tail" is by position, and a restart follows the same rule.** A
  check warming up (a subscribe, a new identity, and during recovery a
  check without a snapshot section) replays the last two segments, the
  active one and the newest closed one, whatever form the older ones are
  in. Options were by form (skip `.col`: decisions would then depend on
  how far the child had got, and a compacted store would decide unlike an
  uncompacted one, breaking the equivalence machine) or by position
  (this: deterministic, the same with and without compaction). It changes
  decisions for a store with more than two segments even when nothing is
  compacted, which is what the user decided ("checks work on fresh
  data"); the new ADR records it as narrowing ADR 0029, and the retention
  tests that assume a whole-log warm-up are updated to it.
- **Compaction work reaches the writer as items on its queue, not as a
  timer.** writer.py's invariant is "no store work of its own between
  batches (no timer, no idle round)". Options were waiting for traffic (an
  idle tenant would never finish a compaction) or a timer (work no event
  caused). Instead, the thread reading the child's pipe posts "records
  ready" to the writer's queue, and each slice that leaves more to write
  posts the next one: the writer still does only what an item on its
  queue asks, in order with batches. The compaction steps are store
  methods (begin, write a slice, commit, abort), so the `MemoryMedium`
  tests and the sweeps drive them deterministically without a writer or a
  child. `/status`'s "after every batch" stays about delivery rounds;
  compaction items run none.
- **The child reads the closed segment by path; the builder is a pure
  function.** The encoding is `records -> col records` with no medium in
  it; the child wraps it with a read of `wal/<start>.seg` by path (on
  disk, the segment is immutable once closed). Tests call the pure
  function in-process. Options were the writer sending the segment's
  records over the pipe (tens of MiB through the writer thread under the
  GIL, against goal 3). So the sweeps cover the writer's half (the
  medium changes), and property tests cover the pure half. The claim "the
  sweeps cover the whole protocol" means the medium-changing half; the
  child's read is a read.
- **Blocks are bounded; a series has as many as it needs.** A WAL record
  carries at most `MAX_PAYLOAD_SIZE` (64 KiB, ADR 0002), and a busy
  series in a 64 MiB segment, the non-sample records, and an index over
  100k series don't fit one record. So: a series' samples are split into
  blocks of at most a fixed sample count and at most one record each
  (bounds left to the builder), each block with its own index entry (its
  time range, count, min and max); the non-sample records and the index
  span as many records as they need, and `COL_END` gives the index's
  first record and its record count. Options were raising the cap for
  `.col` files (a second record format, in the format kept for years) or
  this. Bounded blocks also make a short query over a busy series cheaper:
  it decodes only the blocks in range (Prometheus' chunks and
  VictoriaMetrics' blocks are bounded for the same reason).
- **Every closed segment but the newest is compacted, oldest first.** The
  trigger is "after a roll, or after a compaction ends, if an older `.seg`
  than the newest closed one exists": that drains a backlog (a store
  opened with many `.seg` files, a child slower than the roll rate) one
  segment at a time. Retention wins: a segment deleted while being
  compacted cancels its job (the partial `.col` is deleted with it, the
  child's late answer is dropped). A mix of `.seg` and `.col` among older
  segments is a normal, transient state, not a fault; a backlog does not
  appear on `/status` *(it could later, as a gauge, if it turns out to
  matter)*.

## Left to the builder

- The exact byte layouts: value flags, the record frame, varint details,
  the new record types' numbers.
- The naming of `.col`.
- The child process mechanism (`multiprocessing` or `subprocess`), the
  pipe's framing, the timeout, and the retry delay.
- The slice size per gap between batches.
- How `COL_END` is found.
- The signature of the read API.
