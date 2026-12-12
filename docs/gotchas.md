# Gotchas

Behaviour of gregoreo that is correct, deliberate, and still likely to surprise
you. Each entry says what you might expect, what happens instead, why, and
where the decision is recorded. The ADRs explain the reasoning in full; this
page exists so you meet these on purpose, not in an incident.

New entries are added whenever a change creates behaviour like this. A
reviewer who finds a surprising behaviour missing here treats it as a finding.

## Ingestion

### An older sample of a series is refused, and vmagent then drops it

- **You might expect:** samples that arrive late are stored in their place.
- **What happens:** each series is kept in time order. A sample older than the
  series' last one is refused (400 on remote write). vmagent does not retry a
  400, so those samples are lost.
- **What to do:** run vmagent with `-remoteWrite.queues=1`. With several queues,
  blocks held back by a 503 or a slow write are retried by several workers at
  once, and a newer block can overtake an older one.
- **Why:** checks replay deterministically only over ordered input. Storing a
  late sample but keeping it out of checks (watermark semantics) is a
  candidate for later, not scheduled.
- **Where:** README ("remote write"), ADR [0033](adr/0033-remote-write-ingestion.md).

### One bad sample does not fail its batch

- **You might expect:** a batch (a scrape, a remote-write request) is accepted or
  refused as a whole.
- **What happens:** bad samples (out of order, an empty label value, labels the
  log can't encode) are rejected one by one and reported in the result. The
  rest of the batch is written.
- **Where:** README ("Group commit"), ADR [0013](adr/0013-group-commit-one-record-per-batch.md),
  [0037](adr/0037-labels-normalized-at-ingest.md).

## Checks

### A check measures time from sample timestamps, never the wall clock

- **You might expect:** `for_duration: 5m` means five minutes on the clock.
- **What happens:** it means five minutes between sample timestamps. A series
  that stops reporting never fires or resolves a check on its own: absence of
  data is not a check, and belongs to a wall-clock system alert. A NaN sample
  counts as no sample (Prometheus uses NaN as a staleness marker).
- **Why:** so replaying the log reproduces every decision exactly.
- **Where:** ADR [0005](adr/0005-data-time-in-checks.md).

### A check warms up from the hot tail only, not from all retained data

- **You might expect:** a check added at runtime, or one restarted without
  saved memory, replays everything the log still holds.
- **What happens:** it replays only the samples from the start of the newest
  closed segment onward (the "hot tail"), on subscribe and on restart alike.
  Older samples are still stored and readable; they just don't reach checks.
  Series definitions, dropped series and HA leader changes still come from
  the whole log. A check restored from a snapshot keeps its saved memory.
- **Consequence:** a check with a long window (say `for_duration` longer than a
  segment's span) may start without the history that would let it fire at
  once. It fires once enough new samples arrive.
- **Why:** checks work on fresh data, and compacted history (`.col`) never has
  to be decoded for alerting.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("The hot tail"), which narrows ADR
  [0029](adr/0029-retention-ttl-per-tenant.md).

### A check removed from config and added back is a new check

- **You might expect:** re-adding a check with the same identity resumes where
  it left off.
- **What happens:** removing it closes the identity (`CheckRemoved`). Added back,
  it starts fresh and warms up from the hot tail, even if the newest snapshot
  still holds the memory of the old one.
- **Why:** that memory would reach back across a period when the check didn't
  exist.
- **Where:** ADR [0026](adr/0026-config-from-the-repo-identity-and-config-applied.md),
  ADR [0040](adr/0040-compacted-segments.md) ("The hot tail").

### Subscribing the same identity twice may restore the older memory

- **What happens:** `store.subscribe` (a tool for tests and embedding, not a
  config path) can subscribe a check whose identity is already in the newest
  snapshot. If no segment rolled since, the next restart restores the memory
  saved for the older object, which may differ from what the newer one held
  just before the restart.
- **Why it's accepted:** it can't happen through config, and at-least-once
  delivery makes the possible repeated notification harmless.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("The hot tail"); `subscribe` in `gregoreo/application/store.py`.

### Where the hot tail starts depends on where segments rolled

- **You might expect:** two stores fed the same samples warm a check up from the
  same samples.
- **What happens:** the hot tail is defined by position (the newest closed
  segment), not by time. Facts take space in the log too: a store that
  compacted wrote `SegmentCompacted` facts, so its segments can roll at other
  samples, and its checks warm up from a slightly different first sample.
- **Why:** a position rule needs no clock and is the same on subscribe and on
  restart. A time rule would need a definition of "now".
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("The hot tail").

### A quarantine older than the hot tail still holds

- **You might expect:** after a restart, a quarantined check is re-judged on
  the samples it replays.
- **What happens:** the `CheckQuarantined` fact decides, by its LSN, whatever the
  check replays. A check quarantined by a sample before the hot tail stays out
  from that sample on. No new fact is written, and `/status` shows the same
  problem.
- **Where:** ADR [0007](adr/0007-quarantine.md), [0038](adr/0038-problems-are-facts.md).

## Delivery

### A notification can arrive twice

- **What happens:** delivery is at least once. After a crash, transitions whose
  delivery wasn't recorded yet are sent again. A failing notifier stops the
  round at the first failure and is retried later; it never fails ingestion.
- **What to do:** deduplicate on `(check, series_id, lsn)`.
- **Where:** ADR [0006](adr/0006-at-least-once-delivery.md),
  [0009](adr/0009-delivered-records-in-the-wal.md).

### Decisions made during warm-up are not sent one by one

- **What happens:** a check warming up replays the hot tail to rebuild its
  state, and the transitions that replay decides are discarded, not
  delivered. A check added through config then announces where it ended up:
  each series it ends FIRING is sent once as OK -> FIRING at the
  `ConfigApplied`. A check added with `subscribe` (tests, embedding) announces
  nothing; only its decisions on new samples go out.
- **Where:** ADR [0006](adr/0006-at-least-once-delivery.md),
  [0026](adr/0026-config-from-the-repo-identity-and-config-applied.md).

## Storage

### A fact can be gone from the log while its state lives on

- **You might expect:** if `/status` reports a problem, the fact that started it is
  in the log.
- **What happens:** a fact such as `DeliveryFailing` is written once, when the
  problem starts. Retention may delete its segment later; the state carries on
  in every snapshot since. Ask `/status`, not the log, for the current state.
- **Where:** ADR [0027](adr/0027-snapshot-at-the-start-of-each-segment.md),
  [0038](adr/0038-problems-are-facts.md).

### An idle tenant's files outlive its TTL until its next write

- **You might expect:** once a segment is past the TTL, its file is deleted,
  whether or not the tenant still writes.
- **What happens:** segment files are deleted only at a roll, and a tenant that
  stopped writing doesn't roll, so its old segments stay on disk. What it
  answers is not affected: `latest` and `read_series` skip a sample older
  than the clock minus the TTL whenever they are asked, and the samples of a segment a disk
  limit deleted (within the TTL) leave memory with it, so neither `latest`
  nor a resend's duplicate check finds them. The store answers exactly
  what a store restarted at that moment would.
- **Why:** retention runs on the store's own write path, with no timer (the
  store has no thread): a segment, a TTL drop and an evicted sample all wait
  for the same roll. Reads apply the TTL themselves, with the predicate a
  start's eviction uses, so no answer depends on when the last roll was.
  An idle delivery tick that would also delete files is a later project.
- **Watch out:** the log's own `TenantLog.read_series` is a plain read with
  no clock, so it does return those samples until the files go. Read through
  the store (`TimeSeriesStore.read_series`) unless you want what is on disk.
- **Where:** `TimeSeriesStore.latest`, `read_series`, `_retain` and `_delete_segment` in
  `gregoreo/application/store.py`, ADR [0029](adr/0029-retention-ttl-per-tenant.md);
  the cases were found by the compaction time-lapse
  (`tests/test_compaction_store.py`) and fixed as ADR 0029's amendment
  records.

### A damaged oldest segment stops a disk-limit deletion, with its fact written

- **You might expect:** a segment about to be deleted can't matter any more, so
  damage in it is skipped, or the deletion leaves no trace.
- **What happens:** the log's delete reads the segment first (its catalog
  check and each series' newest time, which the store trims memory by). On
  damage it raises WalCorrupted before deleting anything, and the store
  stops. The RetentionForced naming the segment is already written and
  synced; a restart replays that segment too and refuses it the same way.
  Damage in the next segment doesn't matter here: only the deleted one is
  read.
- **What "damage" means for a `.col`:** its delete decodes no block
  (`compacted.skim`). It checks the file's records and offsets, the
  physical hash, the layout, the index order, and the definitions and
  drops put back at their LSNs; it takes the newest times from the index.
  So every torn or flipped byte stops it, a block's included (the physical
  hash covers them), but a block forged past the hash (resealed) is
  deleted unseen, and a forged index entry trims memory by a wrong time
  until the next start, which refuses the file.
- **Why:** deleting a segment it couldn't read would let memory keep samples a
  restart wouldn't have, and skip the catalog check that keeps series from
  coming back. Reading before the fact would read the segment twice for the
  same outcome (the restart refuses either way). Not decoding the blocks:
  retention runs on the writer thread, and decoding an 8 MiB segment's
  blocks took 1.66 s there (0.12 s skimmed), a stall per deleted segment.
- **Where:** `TenantLog.delete_segment`, `TimeSeriesStore._delete_segment`,
  `compacted.skim`; ADR [0040](adr/0040-compacted-segments.md) ("Retention
  deletes a `.col` without decoding a block");
  `test_a_corrupt_deleted_segment_stops_the_store_and_the_restart_refuses`,
  `test_skim_does_not_see_a_forged_block_body`.

### A compaction cancelled by retention answers False, not an error

- **You might expect:** retention waits for a segment's compaction to finish, or
  the compaction fails loudly when its segment disappears.
- **What happens:** retention deletes the segment anyway, with the `.col` being
  written. The store's next `compaction_write` or `compaction_commit` for that
  segment returns False, and the caller drops the job. The store raises
  nothing; `serve`'s Compactor logs the dropped job as a WARNING, as it logs
  every job it gives up, and starts the next segment at once (see "A failed
  compaction is retried quietly" below).
- **Why:** a disk limit exists for when the disk is filling up; a slow builder
  must not hold it back. Retention may run between any two steps of a job, so
  a cancellation is ordinary, not an error.
- **Where:** `TimeSeriesStore._delete_segment` and the compaction methods in
  `gregoreo/application/store.py`, `gregoreo/infrastructure/compactor.py`,
  ADR [0040](adr/0040-compacted-segments.md) ("Who builds, who writes, who
  commits").

### A `.col` being written counts toward the disk limit

- **You might expect:** a disk limit counts the segments, one file each, so a
  compaction in progress changes nothing until it commits.
- **What happens:** `TenantLog.size()` counts every file on the medium but
  the audit, a partial `.col` included, from its first record. While a job
  is open, its segment takes its `.seg` plus what of its `.col` is written,
  so a roll in the middle of a job can find the log over the limit and
  delete one segment more than it would have a moment later, once the
  `.seg` is retired.
- **Why:** the limit is what the disk holds, and the `.col` is on the disk.
  Leaving it out would let a job push the disk past the limit by up to a
  `.col` (a twentieth of a segment, for real data) with nothing counting it.
- **Where:** `TenantLog.size`, ADR [0040](adr/0040-compacted-segments.md)
  (Consequences); `test_size_counts_a_partial_col`.

### A failed compaction is retried quietly, and an idle tenant retries only when it writes

- **You might expect:** a compaction that fails stops `serve`, shows on
  `/status`, or is retried on a timer until it works.
- **What happens:** a build that raises, a child that dies, a build past the
  10-minute timeout (its child is killed), a pool that can't be started, or
  a job cancelled by retention: each logs one WARNING (logger
  `gregoreo.infrastructure.compactor`) and nothing else. No fact in the log,
  no `/status` problem, no fail-stop. The `.seg` stays, valid, and is tried
  again once 60 s have passed, at the next trigger: a batch, or another
  job's end. No timer retries it, so a tenant that went idle retries when it
  writes again. If retention deleted the segment meanwhile, there is
  nothing to retry: the next segment starts at once, with no delay.
- **A segment that fails every time holds up all the others:** compaction
  goes oldest first, so every newer segment waits behind it and stays a
  `.seg`. The cost is the whole backlog's disk, not one segment's, until
  retention deletes the stuck segment; with no TTL and no disk limit, that
  is never. Each WARNING (one per retry delay) names the stuck segment and
  the backlog it holds up (`N segments (B bytes) not compacted`): a count
  that keeps growing there means a builder bug or a damaged `.seg` to look
  at. Skipping it was rejected: every closed segment but the newest is a
  `.col`, and a `.seg` left among them would break that rule (ADR [0040](adr/0040-compacted-segments.md),
  head-of-line blocking).
- **Why:** the `.seg` is whole, so a failed compaction loses nothing; a
  fail-stop would turn a disk-saving chore into an outage. The writer does
  only what an item on its queue asks (no timer), and the delay keeps a
  segment that fails every time from a hot loop of spawns. A failure of the
  writer's own appends or sync to the `.col` is different: that is the log's
  disk failing, and it is fail-stop (exit 70) like any other.
- **Where:** `gregoreo/infrastructure/compactor.py` (`TIMEOUT_S`,
  `RETRY_AFTER_S`, `maybe_start`, `_given_up`), ADR [0040](adr/0040-compacted-segments.md) ("Who builds, who
  writes, who commits"), segment compaction spec
  ("The protocol", "Compaction work reaches the writer as items on its
  queue"); `test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay`.

### `serve` runs a second Python process

- **What happens:** from its first compaction on, `serve` has a child process
  (`python -c "from multiprocessing.spawn import spawn_main; ..."`, beside
  multiprocessing's resource tracker). It reads closed segments and builds
  their `.col`; it never writes. It stays for the next job, and exits with
  `serve`: on SIGTERM, after a fail-stop, and after a `kill -9` too (it waits
  on its parent and exits once it's gone). A build stuck past the timeout is
  killed, and a new child is spawned for the next job. The child ignores
  Ctrl-C (SIGINT reaches the whole foreground process group): `serve` stops
  on it and kills the child as it closes, so a build in flight never turns
  into an error on the writer's side.
- **Why:** building a `.col` is CPU work in Python; on a thread of `serve` it
  would hold the GIL against the writer, which would make alerts late. A
  fork would copy `serve` mid-flight; spawn starts a clean interpreter.
- **Where:** `gregoreo/infrastructure/compactor.py` (`spawn_pool`), segment
  compaction spec ("Who builds and who commits"), ADR [0040](adr/0040-compacted-segments.md).

### Every append is synced, and a compacted segment costs one fsync per record

- **What happens:** every write to the log (a batch, a fact, a piece of a `.col`)
  is fsynced before it counts. Compaction writes a `.col` in 64 KiB records,
  so its fsyncs scale with the segment's size, not with its number of series.
- **Why:** the WAL is the only source of truth; nothing is acknowledged that a
  power cut could take back.
- **Where:** ADR [0003](adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0039](adr/0039-the-disk-medium.md), [0040](adr/0040-compacted-segments.md) ("Packed records, because every
  append is synced").

### The newest closed segment is never compacted

- **What happens:** every closed segment except the newest becomes `.col`. The
  newest stays a plain `.seg`, because it is the hot tail checks read.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("What is compacted, and when").

### A segment spanning more than 2 GiB is not compacted

- **What happens:** a segment longer than `MAX_COL_SPAN` (2**31 bytes) stays a
  `.seg`; compaction skips it, and building one is refused.
- **Why:** the bound is a format constant, checked before anything is
  decompressed, so a forged `.col` can't make recovery inflate an unbounded
  amount. A bound taken from the file itself would protect nothing.
- **Where:** `gregoreo/infrastructure/compacted.py`, ADR [0040](adr/0040-compacted-segments.md) ("Format bounds").

### How small a `.col` gets depends on your values

- **What happens:** timestamps at a steady interval and values with few decimal
  digits compress to about a byte per sample (1.1 for a real node_exporter,
  with 8 MiB segments; 2.4 with 1 MiB ones, since a block of few samples
  costs more per sample). Full-precision floats become
  long decimal mantissas (or raw 8 bytes, when a block's values can't share
  one exponent, and for NaN, infinities and -0.0) and compress far less.
- **A single zero costs a block its exponent:** `0.0` is the decimal (0, 0),
  so one zero among round values (thousands, say) pulls the block's shared
  exponent down to 0, and every other mantissa carries its zeros again:
  4096 round thousands take 6,375 bytes, 10,924 with 2% zeros among them.
  Deliberate in format version 1; a zero that fits any exponent changes
  what the encoder writes and the decoder accepts, so it waits for a
  format version 2, if real data shows the cost (the node_exporter figures
  include its zeros).
- **Why:** compaction is lossless, bit for bit, NaN payloads included, so values
  are never rounded to fit.
- **Where:** `gregoreo/infrastructure/column_codec.py`, ADR [0040](adr/0040-compacted-segments.md) ("The codec",
  "Measurements").

### `read_series` answers segment by segment, by series ID, not in time order

- **You might expect:** a range read returns samples sorted by time, or in the
  order they were written.
- **What happens:** segments come oldest first; within a segment, series come
  by ID ascending, each series' samples in time order. Two series' samples
  interleave in time only across segments. A caller that wants one time
  order across series sorts.
- **Why:** it is the order a `.col` stores its blocks in, so a `.col` is read
  in one pass over its index, and a `.seg` is sorted into it. One order for
  both forms is what lets a test compare a store with its compacted self.
- **Where:** `TenantLog.read_series` in `gregoreo/infrastructure/tenant_log.py`,
  `tests/test_read_series.py`.

### A range read checks only what it reads

- **You might expect:** reading from a `.col` checks the whole file, as recovery
  does.
- **What happens:** `read_series` reads a `.col`'s end, index and header, and
  the blocks its index picks, each record under its CRC. It doesn't check the
  physical hash or the blocks it skips. The index must be in the order its
  builder writes (series, then time, no block named twice, a series' blocks
  apart in time), a decoded block must match its entry (series, count,
  first and last time), and its times must strictly increase, or the read
  raises `WalCorrupted`. So the one lie a range read can't see is an
  omission: an entry left out of the index, or one whose time range makes
  the read skip its block, leaves those samples out of the answer. A
  sample is never returned twice or out of order.
- **Why:** checking the whole file would decode every block, which the index
  exists to avoid. Every `.col` is checked whole, index against blocks
  included (`compacted.expand`), by its builder before it is committed and by
  every recovery after. While `serve` runs, bit rot in what a read touches is
  caught by each record's CRC; changed bytes under a CRC that still matches
  are a forgery (see below), not rot.
- **Where:** `compacted.read_tail`, `compacted.select` and `compacted.read_block`
  in `gregoreo/infrastructure/compacted.py`; fuzzed in
  `tests/test_fuzz_decoders.py`,
  `test_every_reader_refuses_a_block_whose_times_do_not_strictly_increase`.

### The `.col` hash detects damage, it doesn't prove origin

- **What happens:** the sha256 in `COL_END` catches torn or flipped bytes. Anyone
  who can write to `wal/` can also recompute it.
- **Why:** integrity, not authentication; protecting the data directory is the
  filesystem's job.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("Lossless, proven by the builder; integrity, not
  authentication").

### A `.col` that belongs to another log is refused, not deleted

- **What happens:** if `wal/` holds a `.col` whose log id isn't this log's (for
  example, copied from another tenant), `serve` refuses to start and leaves the
  file alone. It never deletes data it can't account for.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("Recovery").

## Operations

### A corrupted log exits 65, and `serve` won't repair it

- **What happens:** `serve` exits with 65 (`EX_DATAERR`) and one line on stderr.
  A torn tail (an interrupted last write) is repaired silently; corruption
  anywhere else is refused, so nothing is lost by guessing.
- **Exit codes:**

  | code | meaning |
  |---|---|
  | 0 | stopped by SIGTERM or SIGINT |
  | 2 | refused at start: bad arguments or config, or the data directory is locked by another `serve` |
  | 65 | corrupted log |
  | 70 | the disk failed (EIO, ENOSPC), at start or while running; the same as fail-stop |
  | 1 | anything else |

- **Where:** ADR [0003](adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0039](adr/0039-the-disk-medium.md).

## Testing gregoreo

Surprises met while testing gregoreo itself. They matter to anyone writing a
test here, and to the Rust port, which is tested against this version.

### A sleep is a lower bound, never a margin

- **What happened:** a kill meant to land before `serve` bound slept up to
  20 ms after start, on the reasoning that a start takes longer. A loaded
  macOS CI runner overslept it past the bind, and the test failed.
- **Rule:** a test must not depend on the scheduler being fast. Make the
  condition hold by construction (here: kill at once, with no sleep) instead
  of guessing a margin. Narrowing a margin only makes the flake rarer.
- **Where:** `tests/test_kill9.py`.

### `kill -9` does not lose unsynced data

- **What happens:** killing a process leaves the page cache alone, so data
  written but never fsynced survives. A missing fsync passes every kill test.
- **Rule:** power cuts are tested by the system-call sweep
  (`tests/test_disk_crashes.py`), which drops what wasn't synced, and by
  LazyFS. Kill tests cover the real process: its threads, signals and
  recovery.
- **Where:** `tests/test_kill9.py`, ADR [0039](adr/0039-the-disk-medium.md).

### A process pool's worker outlives a parent that was killed

- **What happened:** with a plain `ProcessPoolExecutor`, a `kill -9` of the
  parent (or `os._exit`, which fail-stop uses) left the worker and
  multiprocessing's resource tracker running, orphaned, waiting for work
  for ever. The worker holds its own end of the call queue, so it never
  sees EOF. Every restart of `serve` would have leaked one. It was found by
  hand while writing the Compactor; no test had killed a parent with a
  live pool.
- **Rule:** a test that kills a process with children checks that the
  children go too. The pool's initializer waits on the parent's sentinel
  and exits with it.
- **Where:** `gregoreo/infrastructure/compactor.py` (`_exit_with_parent`),
  `tests/test_compactor.py` (`test_a_worker_dies_with_its_parent`, `-m process`).

### A fuzz test that fails in its own setup tests nothing

- **What happened:** a decoder fuzz test decompressed one record of a zstd
  stream that spans several records, so its setup raised before any decoder
  ran. That one failed loudly. Its first fix was quieter: streams of several
  records were skipped from zstd-level damage and fell through to a trivial
  one, so the test passed while no longer damaging what it was written for.
  A review caught it.
- **Rule:** build damaged inputs with the builder's own code (here
  `compacted._stream_records`), not with a second copy of its layout, and
  check that the damage actually reaches the decoder.
- **Where:** `tests/test_fuzz_decoders.py`.

### A `.col` record is not a unit you can decode alone

- **What happens:** each column stream (`COL_RECORDS`, `COL_FRAME`, `COL_INDEX`)
  is one zstd frame cut into 64 KiB records. Only the joined records
  decompress. A test or tool that reads one record of a stream fails as soon
  as a stream grows past one record, and small test data hides it.
- **Where:** `gregoreo/infrastructure/compacted.py`, ADR [0040](adr/0040-compacted-segments.md) ("The `.col` is a
  record file").

### A crash sweep must pin which states are allowed, not only that recovery works

- **What happened:** a two-phase crash sweep accepted any checkpoint of the
  protocol after the second crash. A restart that lost a durable
  `SegmentCompacted` fact passed all 194 cuts. Now each phase may only reach
  checkpoints at or after what the previous phase proved durable.
- **Rule:** after a crash, the log must read as just before or just after the
  step that was cut, and never as earlier than what was already durable.
- **Where:** `tests/test_compaction_crashes.py`.

### A segment written straight to TenantLog must keep each series in time order

- **You might expect:** a test can write any samples through `TenantLog`
  (as `tests/test_compacted.py` does, below the store) and compact them.
- **What happens:** the log takes them, but `build` refuses the segment
  (`CompactionFailed`) if a series' samples don't strictly increase in
  time: every reader of a `.col` block refuses one whose times repeat or
  go back. A store never writes such a segment (its registry refuses an
  out-of-order sample), so property tests that draw raw times sort them
  per series first (`_in_time_order` in `tests/test_compacted.py`).
- **Where:** `compacted.read_block`, ADR [0040](adr/0040-compacted-segments.md)
  ("A block's times strictly increase").

### A reference model can be wrong too

- **What happened:** the equivalence machine's model of check memory assumed a
  check with no section in the newest snapshot starts over. It doesn't when
  the check is quarantined, or when its identity was subscribed again with
  no roll since. Random seeds found it; the store was right.
- **Rule:** when a model and the store disagree, find out which one is wrong
  before changing either, and write the answer into the model's docstring.
- **Where:** `tests/test_snapshots.py`.
