# Compacted segments: closed history in a columnar form for dashboards

Status: draft, 2026-12-12. **Blocked on the disk medium** (the user's
decision of 2026-12-12, option A). Segments exist only on `MemoryMedium`
today, and `serve` runs on a single WAL file (`open_store`, ADR 0023: "a
disk medium comes later"). The disk medium is its own project and comes
first. This document is revisited against it, then approved.
(Update, 2026-12-12: the disk medium is built, ADR 0039. Segments live in
`wal/` on a `DiskMedium`, `serve` is `python -m gregoreo serve`, and
`open_store` is gone. The revisit is still to do.)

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
  segment in another form, not an extra stateful file. A temporary
  working file sits next to it until commit, and recovery cleans it up.
  The user accepted this as within "one WAL plus derived files" (ADR
  0018; memory: single WAL file). (The single-file mode itself is
  removed, ADR 0039; "one WAL" now means the segments in `wal/`.)

## Design

Calls marked *(my call)* were settled without the user and are listed
for review.

### The compacted segment

One file per segment, replacing `wal/<start>.seg` with
`wal/<start>.col` *(my call; naming left to the builder if a better one
fits)*. It holds:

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

   Each block is compressed with zstd on its own, so a reader decodes
   only the series it asks for.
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
7. **A trailer.** It holds the index's offset and a hash of the whole file
   (the physical artifact hash, separate from the chain hash). Cold
   storage verifies uploads and downloads with it.

A reader opens the trailer, reads the index, and decodes only the blocks
it needs.

### Lossless, proven by the builder

The child process builds the compacted file. Then, before handing it
over, it rebuilds every logical record from it and compares them with
the WAL segment's records byte for byte. It also checks that the chain
hash and the physical hash both match. A file that fails this check is
deleted and reported, and the WAL segment stays.

### The protocol: build, verify, commit

1. **Trigger.** At a roll, the writer thread notes the segment that has
   just become second newest.
2. **Build.** The writer thread starts the child process, or hands it the
   job. The child reads the closed WAL segment, which is immutable, and
   writes `wal/<start>.col.tmp`, then syncs and verifies it.
3. **Hand-over.** The child reports success, along with the physical
   hash.
4. **Commit, on the writer thread, between batches:**
   - rename `.col.tmp` to `.col`;
   - append the fact `SegmentCompacted(start, physical_hash)` to the WAL
     *(my call: a fact, so recovery knows which form holds and the audit
     can say when)*;
   - delete the `.seg`.

   The order of these three steps is the builder's call, as long as every
   crash point leaves exactly one representation that recovery accepts.
   The spec only fixes the invariant: the old form lives until the new
   one is verified and committed.
5. **Failure.** A child that crashes, hangs past a timeout, or reports a
   failed check leaves the WAL segment as it is. `serve` logs it and tries
   again later (at the next roll, or after a delay). It is never a
   fail-stop: the WAL segment is still valid.

### Recovery

- **Both forms are valid.** Recovery accepts a segment as `.seg` or as
  `.col`.
- **Reading a `.col`.** For a `.col`, it reads the logical records through
  the decoder, checks the chain as today, and checks the physical hash.
- **A `.col.tmp` is leftover work.** It is deleted in `finish_recovery`
  (ADR 0038), never before the last possible refusal.
- **A `.seg` and a `.col` for the same segment** after a crash in the
  commit step are resolved by the fact. If `SegmentCompacted` is durable,
  the `.col` holds and the `.seg` goes. If not, the `.seg` holds and the
  `.col` goes. Again, this happens in `finish_recovery`. If the fact
  exists and the `.col` doesn't verify, recovery refuses.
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

## Testing (ADR 0024)

- **Coverage.** 100% branch coverage, with and without the fuzz file.
- **Encoders.** Every encoder has a decoder fuzzed with Hypothesis.
  Arbitrary bytes either decode to something that re-encodes to the same
  bytes, or raise `WalCorrupted`.
- **Lossless round trip as a property.** For any sequence of records the
  store can write, rebuilding from the compacted form gives the same
  records byte for byte. The generated floats cover NaN payloads, ±Inf,
  -0.0, subnormals and decimals at the edge of exactness.
- **Crash sweeps.** `for_each_failure` runs over the commit, and over
  every point of the build that touches the medium. Every crash point
  recovers to exactly one valid form of the segment, with the same
  records.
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

## Left to the builder

- The exact byte layouts: value flags, the record frame, varint details.
- The naming of `.col`.
- The child process mechanism (`multiprocessing` or `subprocess`), the
  timeout, and the retry delay.
- The signature of the read API.
- The order of the commit's three steps, within the invariant.
