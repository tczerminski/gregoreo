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
- **Why:** checks replay deterministically only over ordered input. Late
  samples are planned through a watermark, a fact in the log saying how far
  a tenant's data time has reached, with its own ADR and benchmark (ADR
  [0044](adr/0044-the-check-language-and-the-config-compiler.md), "Decision
  4: the watermark").
- **Where:** [docs/features.md](features.md#pointing-prometheus-and-vmagent-at-gregoreo), ADR [0033](adr/0033-remote-write-ingestion.md).

### A resend older than the hot tail is refused as late

- **You might expect:** a sample sent again (a sender's retry) is accepted as a
  duplicate as long as it is retained, as it was before.
- **What happens:** a resend is a duplicate (204, nothing written) only if
  the registry still holds that sample: the hot tail (the newest closed
  segment and the active one) and each series' newest sample. A resend of an
  older sample is refused as out of order (`OutOfOrderSample`, a 400 on
  remote write), live and after a restart alike. The sample is still in the
  log and readable (`read_series`); only the resend is refused.
- **Why:** memory is bounded by the hot tail, not the TTL, and a restart
  replays only the hot tail; holding every retained sample to recognize
  old resends would make memory grow with the TTL again and make live and
  restart decide differently. Prometheus and vmagent resend within minutes,
  and the hot tail at 64 MiB covers hours.
- **Where:** `SeriesRegistry` (`_is_duplicate`, `roll`) and `Series.value_at`,
  ADR [0042](adr/0042-local-recovery.md) ("The behaviour that changes for
  users"), [0029](adr/0029-retention-ttl-per-tenant.md) (amendment, local
  recovery).

### One bad sample does not fail its batch

- **You might expect:** a batch (a scrape, a remote-write request) is accepted or
  refused as a whole.
- **What happens:** bad samples (out of order, an empty label value, labels the
  log can't encode) are rejected one by one and reported in the result. The
  rest of the batch is written.
- **Where:** [docs/features.md](features.md#group-commit), ADR [0013](adr/0013-group-commit-one-record-per-batch.md),
  [0037](adr/0037-labels-normalized-at-ingest.md).

## Checks

### A check measures time from sample timestamps, never the wall clock

- **You might expect:** `"debounce": "5m"` means five minutes on the clock.
- **What happens:** it means five minutes between sample timestamps. A series
  that stops reporting never fires or resolves a check on its own: absence of
  data is not a check today (planned as `absent`, decided in data time
  through a watermark, ADR
  [0044](adr/0044-the-check-language-and-the-config-compiler.md)). A NaN
  sample counts as no sample (Prometheus uses NaN as a staleness marker).
- **Why:** so replaying the log reproduces every decision exactly.
- **Where:** ADR [0005](adr/0005-data-time-in-checks.md).

### A count debounce is a duration that depends on the scrape interval

- **You might expect:** `"debounce": 3` is a fixed wait, or counts samples
  across all the series the check matches.
- **What happens:** it counts samples **per series**: the third sample in a
  row above the threshold *of that series*, so 3 scrapes of it. The sample
  that opens the wait counts as the first, so at a 15 s scrape it fires 30 s
  after the first sample above, at a 1 s scrape 2 s after. The real time
  changes with everything that changes how often a series is sampled:
  - **an HA pair** whose replicas both get through (no `ha` config, ADR
    [0034](adr/0034-ha-pairs-a-leader-per-cluster.md)): two interleaved
    streams fill the count about twice as fast, on values from two
    sources;
  - **a changed scrape interval**: the same file fires sooner or later.
- **Also:** `"debounce": 1` (`Samples(1)`) behaves exactly like no debounce:
  both fire on the first sample above. It is a different definition, so a
  different check identity. `0` is refused: omit the key instead.
- **NaN:** a NaN sample neither counts nor breaks a count. `▲ NaN ▲ ▲`
  with `"debounce": 3` fires on the last sample. A gap longer than `max_gap`
  restarts the count at 1.
- **What to do:** use a duration (`"debounce": "30s"`) when wall time
  matters; a count when "this many observations" is the point, whatever
  their spacing.
- **See it:** the marble diagrams of
  [the phase machine](checks.md#the-phase-machine-drawn) show the dip, the
  NaN, the gap and `debounce 1`; a test runs each of them.
- **Where:** `Samples` and `Duration` in
  [`checks/debounce.py`](../gregoreo/domain/checks/debounce.py),
  [`checks/threshold.py`](../gregoreo/domain/checks/threshold.py) (`_held`),
  ADR [0043](adr/0043-one-check-type.md).

### Renaming `for_duration` to `debounce` by hand turns milliseconds into samples

- **You might expect:** an old check file with `"for_duration": 30000` is
  fixed by renaming the key: `"debounce": 30000`.
- **What happens:** the old keys held milliseconds as a bare integer; a
  bare integer in `debounce` is now a **count of samples**. The renamed
  file loads without an error and waits for 30,000 samples in a row: over
  5 days at a 15 s scrape, so in practice the check never fires.
- **Why it is not refused:** 30,000 is a valid count, and a loader can't
  tell a migrated value from an intended one. The old keys themselves are
  refused, and their message says that an integer is now a count of
  samples, not milliseconds.
- **What to do:** write the old value as a duration string:
  `"debounce": "30s"` (or `"30000ms"`).
- **Where:** `_RENAMED_KEYS` and `_parse_debounce` in
  [`config.py`](../gregoreo/config.py), ADR [0043](adr/0043-one-check-type.md).

### A check warms up from the hot tail only, not from all retained data

- **You might expect:** a check added at runtime, or one restarted without
  saved memory, replays everything the log still holds.
- **What happens:** it replays only the samples from the start of the newest
  closed segment onward (the "hot tail"), on subscribe and on restart alike.
  Older samples are still stored and readable; they just don't reach checks.
  Series definitions and drops below the hot tail come from the catalog,
  HA leaders from the hot tail's snapshot, and both then from the hot tail
  itself. A check restored from a snapshot keeps its saved memory.
- **Consequence:** a check with a long window (say a `debounce` longer than a
  segment's span) may start without the history that would let it fire at
  once. It fires once enough new samples arrive.
- **Why:** checks work on fresh data, and compacted history (`.col`) never has
  to be decoded for alerting.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("The hot tail"), which narrows ADR
  [0029](adr/0029-retention-ttl-per-tenant.md); [0042](adr/0042-local-recovery.md)
  (a start reads only the hot tail).

### A plain projection warms up from the hot tail too

- **You might expect:** a projection that isn't a check (one you `subscribe`
  in a test or an embedding) sees every retained event when it starts.
- **What happens:** like a check, it gets the hot tail: the catalog's
  definitions and drops below it, then every event from the newest closed
  segment on. The same on `subscribe` and after a restart.
- **What to do:** a projection that needs the whole retained log reads it
  through `read_series`.
- **Why:** a restart replays only the hot tail, and live must not see more
  than a restart would. Production subscribes only checks.
- **Watch out (tests):** a full-read store (`TenantLog(full_read=True)`)
  replays the whole log into a plain projection, so it is no oracle for how
  one warms up.
- **Where:** `TimeSeriesStore.subscribe`, ADR [0042](adr/0042-local-recovery.md)
  ("The replay crosses every start").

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
  limit deleted (within the TTL) leave memory with its `RetentionForced`, so neither `latest`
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

### Retention deletes a segment the start never read without reading it

- **You might expect:** a segment about to be deleted is read first, so damage
  in it stops the deletion.
- **What happens:** it depends on whether this process read the segment.
  - **One a local start skipped** (older than the hot tail, never read by a
    query since) is deleted by its `RetentionForced` unread. Damage inside
    it goes with it, unseen; so does the delete's catalog check (no
    definition or drop the catalog lacks), which now guards only segments
    this process read.
  - **One this process read** (the hot tail as it ages, or one a query
    read) is read once more for the catalog check. On damage the delete
    raises `WalCorrupted` before anything is deleted, and the store stops;
    the `RetentionForced` is already written and synced, and the next start
    completes the deletion by that fact without reading the segment again.
- **What "damage" means for a `.col` read here:** the delete decodes no block
  (`compacted.skim`): it checks the file's records and offsets, the physical
  hash, the layout, the index order, and the definitions and drops put back
  at their LSNs. Every torn or flipped byte stops it; a block forged past
  the hash (resealed) is deleted unseen.
- **Why:** reading an old segment at its deletion could refuse a log after a
  start had already repaired it, which breaks "a refused start leaves the
  medium as found"; damage older than the hot tail is `gregoreo verify`'s
  to find. The catalog guard holds by construction (WAL first, then the
  catalog, reconciled at every start). Not decoding blocks: retention runs
  on the writer thread, and an 8 MiB segment's blocks took 1.66 s there
  (0.12 s skimmed).
- **Where:** `TenantLog.delete_segment`, `TimeSeriesStore._delete_segment`,
  `compacted.skim`; ADR [0042](adr/0042-local-recovery.md) ("Retention
  deletes an unread segment unread"), [0040](adr/0040-compacted-segments.md);
  `test_retention_deletes_a_damaged_older_segment_without_reading_it`,
  `test_a_corrupt_deleted_segment_stops_the_store_and_a_local_restart_deletes_it`,
  `test_skim_does_not_see_a_forged_block_body`.

### A start reads only the hot tail and trusts what it doesn't read

- **You might expect:** a start checks the whole log, as it did.
- **What happens:** a start reads the catalog, the newest closed segment and
  the active one (the hot tail), and their snapshots. Every older segment is
  checked against the manifest in the active segment's snapshot by name
  (so its form, `.seg` or `.col`) and size, without being read. A segment
  missing, extra, of the other form or of another size is refused (exit
  65). What passes a start, and only `gregoreo verify` finds:
  - an older segment replaced by another of the same size and form (inside
    the hot tail it is refused: the hot tail is read; a `.seg` is refused
    by compaction's seal too, whose `.col` carries another chain hash than
    the manifest's, and the job fails at every retry until retention
    deletes it);
  - a `.col` whose blocks don't hash to its fact, or that breaks the chain;
  - catalog entries for segments older than the hot tail that disagree with
    them;
  - an older snapshot whose HA leaders or manifest disagree with its log.
- **What to do:** run `gregoreo verify` after anything that touched the disk
  (a restore, a disk error, a copy).
- **Why:** start time and memory no longer grow with the TTL, and once old
  segments are in cold storage a start fetches none of them. Decided: option (b), on condition of exhaustive testing; a local start is
  held to a full read at every step of an equivalence machine.
- **Where:** `TenantLog.recover`, `_check_files`; ADR [0042](adr/0042-local-recovery.md)
  ("What a local start trusts"); `test_a_same_size_replacement_outside_the_hot_tail_is_caught_by_verify_alone`.

### The HA seed is trusted at start

- **You might expect:** a start checks the HA leaders it starts from against
  the log that led to them, as every start did.
- **What happens:** the leaders come from the newest closed segment's
  snapshot and are trusted, like every other field of a snapshot; the
  changes after it are checked against them. The changes that led to that
  snapshot are in segments a start doesn't read. `gregoreo verify` compares
  every retained snapshot's leaders with the replay.
- **Where:** ADR [0034](adr/0034-ha-pairs-a-leader-per-cluster.md) (amendment),
  [0042](adr/0042-local-recovery.md).

### Damage in an older segment is found by its first reader, not at start

- **What happens:** a segment the start skipped is recovered strictly the
  first time something reads it: a query (`read_series`), or `replay` below
  the hot tail. Its frames, CRCs and header (this log, this start) are
  checked then, and damage there raises `WalCorrupted` to that reader. Its
  physical hash and its chain are not: those are `verify`'s.
- **Why:** "verified when read", the same rule cold segments will follow
  once they are fetched on read.
- **Where:** `TenantLog._file`, ADR [0042](adr/0042-local-recovery.md);
  `test_a_damaged_older_segment_is_found_by_its_first_reader`.

### A damaged `.seg` older than the hot tail holds up compaction, not the start

- **What happens:** the start doesn't read it, so it starts. The compactor's
  child reads it and fails on every retry, a WARNING per retry delay naming
  the segment; every newer segment waits behind it (head-of-line) until
  retention deletes it. The same for a `.seg` replaced by another of the
  same size whose records all read: the build succeeds, the seal refuses
  its `.col` (its chain hash is not the manifest's), and the job is aborted.
- **What to do:** a WARNING that names the same segment again and again is a
  reason to run `gregoreo verify`.
- **Where:** ADR [0042](adr/0042-local-recovery.md), [0040](adr/0040-compacted-segments.md)
  ("Who builds, who writes, who commits").

### Every retained segment holds a file descriptor

- **You might expect:** a local start reads two segments, so it holds two
  files open.
- **What happens:** it opens every retained segment, to check its name,
  form and size, and keeps each open for the process's life; each roll
  adds one. With `RLIMIT_NOFILE` below the segment count plus a few (the
  catalog, the audit log, the lock), a start or the next roll fails with
  `EMFILE` (exit 70). Linux's default soft limit, 1,024, is reached at
  about 1,000 samples/s kept a month in 64 MiB segments.
- **What to do:** raise the limit for `ingest` (systemd: `LimitNOFILE=`)
  above the segments the TTL retains, with room to spare.
- **Why:** older segments are opened once and read on demand through the
  open file; opening them on demand instead is a change of its own, due
  before cold storage. On master too.
- **Where:** `TenantLog.recover` (`self._files`), ADR
  [0042](adr/0042-local-recovery.md) "Measurements".

### Memory holds the hot tail, even with no retention at all

- **You might expect:** a store opened without a TTL keeps every sample in
  memory, as it once did.
- **What happens:** at every roll the registry drops each series' samples
  older than the new hot tail, keeping only its newest sample. The log and
  `read_series` keep everything; memory doesn't. `latest` and the out-of-order
  guard are unaffected.
- **Why:** a restart replays only the hot tail, so live holds the same.
- **Where:** `SeriesRegistry.roll`, `Series.roll`, ADR [0042](adr/0042-local-recovery.md)
  ("Memory is the hot tail").

### A series' old newest sample stays in memory until the next roll

- **What happens:** a series keeps its newest sample past the hot tail (so
  `latest` still answers). When it gets a new sample, it holds both, the old
  one and the new one, until the next roll drops the old one. So the samples
  held are at most the hot tail's plus one per series, not the hot tail's
  exactly.
- **Where:** `Series` (its marks), ADR [0042](adr/0042-local-recovery.md); the
  time-lapse asserts the bound every simulated hour (`_held_bounded`,
  `tests/test_compaction_store.py`).

### Every TTL deletion writes a fact and an audit entry

- **You might expect:** only forced deletions (a disk limit) leave a trace.
- **What happens:** every deletion of a segment by retention is a
  `RetentionForced` record before its file goes, with `reason` `"ttl"` or
  `"max_disk_bytes"`, and one audit entry: one each per segment deleted.
  The name is older than the TTL reason. A log with a TTL therefore has
  more records than the same input without one, and LSNs after them shift.
- **Why:** each snapshot carries a manifest of the closed segments, which
  must follow from the snapshot plus the facts after it.
- **Where:** `TimeSeriesStore._forget`, ADR [0042](adr/0042-local-recovery.md)
  ("Every deletion is a fact"), [0029](adr/0029-retention-ttl-per-tenant.md)
  (amendment).

### A start never rolls, even when its active segment is full

- **What happens:** a start delivers but doesn't roll. A segment that facts
  filled (a roll's retention, a compaction's commit) stays the active one,
  past its size, until the next batch rolls it; so does a batch a crash left
  between its write and its roll. An idle tenant's TTL pass waits for its
  next batch after a restart.
- **Why:** live rolls such a segment only at the next batch, and a restart
  must answer what live would (durable LSN, manifest, hot tail, resend
  decisions).
- **Where:** `TimeSeriesStore.__init__` (its last line), ADR
  [0042](adr/0042-local-recovery.md) ("A start never rolls"),
  [0029](adr/0029-retention-ttl-per-tenant.md) (amendment);
  `test_a_restart_after_facts_filled_the_segment_answers_as_live`.

### The audit log is still read whole at every start

- **What happens:** a start reads `audit.log` from its first record, and the
  audit is never deleted, so this part of start time grows with the log's
  lifetime (not with the TTL), by an entry per TTL deletion among others.
- **Why it's left:** cutting the audit into files a start no longer reads
  belongs with cold storage, out of scope for local recovery.
- **Where:** ADR [0031](adr/0031-audit-log.md) (Consequences),
  [0042](adr/0042-local-recovery.md) ("Not in scope").

### A data directory from before local recovery is refused

- **What happens:** `ingest` and `verify` exit 65 on a log whose snapshots are
  version 3 or older ("unknown snapshot version 3"), or whose
  `SegmentCompacted` has no size. No reader of an older format is kept.
  Since one check type (2026-12-13, ADR [0043](adr/0043-one-check-type.md):
  the threshold state carries a sample count) the snapshot is version 5, so
  a version-4 log is refused the same way ("unknown snapshot version 4").
- **What to do:** start such a tenant from an empty data directory.
- **Where:** `snapshot_codec._VERSION`, ADR [0042](adr/0042-local-recovery.md)
  ("Older logs are refused").

### A compaction cancelled by retention answers False, not an error

- **You might expect:** retention waits for a segment's compaction to finish, or
  the compaction fails loudly when its segment disappears.
- **What happens:** retention deletes the segment anyway, with the `.col` being
  written. The store's next `compaction_write` or `compaction_commit` for that
  segment returns False, and the caller drops the job. The store raises
  nothing; `ingest`'s Compactor logs the dropped job as a WARNING, as it logs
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

- **You might expect:** a compaction that fails stops `ingest`, shows on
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
  writes, who commits": the protocol, and work reaching the writer as
  posted items, never a timer);
  `test_a_segment_that_always_fails_holds_back_the_backlog_with_a_warning_per_delay`.

### `ingest` runs a second Python process

- **What happens:** from its first compaction on, `ingest` has a child process
  (`python -c "from multiprocessing.spawn import spawn_main; ..."`, beside
  multiprocessing's resource tracker). It reads closed segments and builds
  their `.col`; it never writes. It stays for the next job, and exits with
  `ingest`: on SIGTERM, after a fail-stop, and after a `kill -9` too (it waits
  on its parent and exits once it's gone). A build stuck past the timeout is
  killed, and a new child is spawned for the next job. The child ignores
  Ctrl-C (SIGINT reaches the whole foreground process group): `ingest` stops
  on it and kills the child as it closes, so a build in flight never turns
  into an error on the writer's side.
- **Why:** building a `.col` is CPU work in Python; on a thread of `ingest` it
  would hold the GIL against the writer, which would make alerts late. A
  fork would copy `ingest` mid-flight; spawn starts a clean interpreter.
- **Where:** `gregoreo/infrastructure/compactor.py` (`spawn_pool`), ADR
  [0040](adr/0040-compacted-segments.md) ("Who builds, who writes, who commits").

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

- **You might expect:** reading from a `.col` checks the whole file, as a full
  read (`gregoreo verify`) does.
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
- **A record it reads must frame whole:** each `COL_BLOCK` record a range
  read decodes from must be blocks head to head that fill it, as `expand`
  frames it, and the entry must name one of those blocks. So a read refuses
  a record whose blocks don't fill it, or an entry that names no block of
  it, even when the block it wants is intact. Damage inside another
  block's body is not seen: the read returns correct data and succeeds. A
  successful range read is no proof the file is whole.
- **Why:** checking the whole file would decode every block, which the index
  exists to avoid; framing a record walks its 12-byte block heads, no zstd
  (at worst about 35 times one block's decode, for one block wanted from a
  record of 1,722 one-sample blocks). Every `.col` is checked whole, index
  against blocks included (`compacted.expand`), by its builder before it is
  committed, and afterwards by `gregoreo verify`: a start no longer reads
  it. While `ingest` runs, bit rot in what a read touches is caught by each
  record's CRC; changed bytes under a CRC that still matches are a forgery
  (see below), not rot.
- **Where:** `compacted.read_tail`, `compacted.select` and `compacted.read_block`
  in `gregoreo/infrastructure/compacted.py`; fuzzed in
  `tests/test_fuzz_decoders.py`,
  `test_every_reader_refuses_a_block_whose_times_do_not_strictly_increase`;
  the framing rule in ADR [0040](adr/0040-compacted-segments.md) (amendment):
  it fixed a bug present since compaction was merged, where a range read
  returned a block `expand` refused.

### The `.col` hash detects damage, it doesn't prove origin

- **What happens:** the sha256 in `COL_END` catches torn or flipped bytes. Anyone
  who can write to `wal/` can also recompute it.
- **Why:** integrity, not authentication; protecting the data directory is the
  filesystem's job.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("Lossless, proven by the builder; integrity, not
  authentication").

### A `.col` that belongs to another log is refused, not deleted

- **What happens:** if `wal/` holds a `.col` whose log id isn't this log's (for
  example, copied from another tenant), `ingest` refuses to start and leaves the
  file alone. It never deletes data it can't account for.
- **Where:** ADR [0040](adr/0040-compacted-segments.md) ("Recovery").

## Operations

### A corrupted log exits 65, and `ingest` won't repair it

- **What happens:** `ingest` exits with 65 (`EX_DATAERR`) and one line on stderr.
  A torn tail (an interrupted last write) is repaired silently; corruption
  anywhere else is refused, so nothing is lost by guessing.
- **Exit codes:**

  | code | meaning |
  |---|---|
  | 0 | stopped by SIGTERM or SIGINT |
  | 2 | refused at start: bad arguments or config, or the data directory is locked by another `ingest` |
  | 65 | corrupted log |
  | 70 | the disk failed (EIO, ENOSPC), at start or while running; the same as fail-stop |
  | 1 | anything else |

- **Where:** ADR [0003](adr/0003-sync-every-record-and-torn-tail-recovery.md),
  [0039](adr/0039-the-disk-medium.md).

### `gregoreo verify` is the full check a start skips, and runs beside `ingest`

- **What happens:** `python -m gregoreo verify --data DIR [--config DIR]`
  reads every retained segment as a full-read start does and writes
  nothing: no lock, no sync, no file created or deleted, on any medium.
- **Exit codes:**

  | code | meaning |
  |---|---|
  | 0 | the log checks out; stdout: `verified N segments, LSN [START, END)`, followed without `--config` by `; check sections checked at the codec level only (no --config)` |
  | 65 | a mismatch, naming the segment and the check (`segment S: ...`) |
  | 75 | the log changed under every pass (a busy `ingest`): nothing found damaged, run it again later |
  | 2 | unusable arguments, an unreadable segment (EACCES), or no log: none of the log's files, or one caught mid-creation, which holds nothing acknowledged. A catalog and audit log whose segments are all gone is 65, as for `ingest` |
  | 70 | any other disk error (EIO) |
  | 1 | anything else, with a traceback: a bug |

- **Beside `ingest`, files go while it reads.** Retention deletes, a
  compaction retires a `.seg`, a restart of `ingest` deletes an aborted
  `.col` or a stale catalog generation. A pass opens every file before it
  reads any, and a file it opened stays readable after `ingest` unlinks it:
  a segment that goes after that was read whole, and is accepted, without
  reading anything again, when the manifest read afresh at the end says a
  fact deleted or retired it. One no fact explains (an operator's `rm`,
  of the active segment too) is 65 at once: `read, then gone, and no fact
  says it went`. If that fresh read meets a deletion in progress, the pass
  is read again. A `.col` committed during the pass (its fact read by the
  pass) is read late, once the whole replay is done, not trusted unread.
  A pass that failed while the log moved for another reason (a file gone
  between the listing and its open, a late `.col` deleted before it was
  opened) is read again, up to 3 passes, when a fresh local read of the
  manifest shows the log moved or accepts the directory as it is now. "The
  log changed under verify 3 times" means a busy `ingest` kept moving it
  that way: exit 75, not 65; run it again (the message names the last
  pass's refusal).
- **Without `--config`** no check's snapshot section is decoded by its check
  type (the snapshot codec still frames it as bytes), so a section only its
  check would refuse passes. The output says so: the success line ends
  `; check sections checked at the codec level only (no --config)`, and
  `VerifyReport.sections_restored` is False. Give the tenant's config to
  check them.
- **The report:** `N` counts a segment whose deletion fact is durable and whose
  delete a crash cut short (the next start finishes it). `END` is where the
  valid records end: a torn tail, which the next start cuts, is accepted and
  not counted.
- **Refusals name the segment**, `segment S: ...`, for a start's refusals too.
- **Where:** `gregoreo/__main__.py`, `verify_log` in `gregoreo/__init__.py`,
  ADR [0042](adr/0042-local-recovery.md) ("`gregoreo verify`");
  `tests/test_verify.py`.

## Testing gregoreo

Surprises met while testing gregoreo itself. They matter to anyone writing a
test here, and to the Rust port, which is tested against this version.

### A sleep is a lower bound, never a margin

- **What happened:** a kill meant to land before `ingest` bound slept up to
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
  sees EOF. Every restart of `ingest` would have leaked one. It was found by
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

### Hypothesis can't `@example` a test that draws with `st.data()`

- **What happened:** the fuzz found a `.col` whose damaged block record a
  range read accepted and `expand` refused, in a test that draws its input
  with `st.data()`. Hypothesis refuses an explicit `@example` on such a test,
  so the found input can't be pinned there.
- **Rule:** pin the input as an `@example` on a sibling test that takes the
  same input as plain arguments, and check that it fails before the fix.
- **Where:** `tests/test_fuzz_decoders.py`
  (`test_any_col_records_read_selectively_exactly_or_are_corruption`, beside
  `test_a_damaged_col_reads_selectively_exactly_or_is_corruption`).

### A mutant that changes nothing observable is not a gap in the tests

- **What happened:** a mutant made a start warm a newly added check from the
  oldest retained segment instead of the hot tail. Every test stayed green:
  the check was an N-of-M over its last 3 samples, so warming it on more
  history ends in the same state. It is an equivalent mutant there, not a
  missed bug. (2026-12-13: N-of-M is removed, ADR
  [0043](adr/0043-one-check-type.md); the time-lapse's check (`_flap`) now
  waits 2 samples in a row, where the same reasoning holds: its state
  depends on its last few samples only.)
- **Another:** `count == debounce.n` in place of `count >= debounce.n` in
  `_held` ([`checks/threshold.py`](../gregoreo/domain/checks/threshold.py))
  survives every test, and is equivalent: a `Samples(n)` window starts at
  1, grows by one a sample, and leaves its phase at the sample that
  reaches n, so its count never passes n. A gap restarts it at 1, and a
  restored count comes from a snapshot of the same definition (the same
  identity, so the same n). `>=` stays because it states the rule ("at
  least n") rather than relying on that argument.
- **Rule:** before adding a test for a surviving mutant, ask whether any
  input can tell it apart; if none can for that check type, record why
  rather than write a test that can't fail.
- **Where:** the time-lapse in `tests/test_compaction_store.py`
  (`_against_full_read`, whose comment says what each comparison catches).

### A structural test proves a call is made, not that it is needed

- **What happened:** a test pins that every deleting crash sweep cuts the
  `fsync`, the `sync_directory` and the `unlink`, so the directory sync
  after an unlink is made. Once a start deleted unread segments by their
  facts, a store-level sweep with that sync removed passed: the next start
  re-deletes the resurrected segment, so the store never sees it. Only a
  sweep that reads the log itself, before any store repairs it, shows the
  harm (the log reads back samples a durable fact removed), and that is
  what any log-level reader in the window (`verify`, a tool) would see.
- **Rule:** for each durability call, keep a behavioural test that fails
  without it, observed below whatever repairs the damage. A structural
  test that the call happens is not that.
- **Where:** `tests/test_compaction_crashes.py`
  (`test_the_delete_sweep_catches_a_forgotten_unlink_sync`),
  `tests/test_disk_crashes.py`
  (`test_a_forgotten_unlink_sync_is_repaired_by_its_deletion_fact`),
  `tests/test_manifest_crashes.py`
  (`test_every_deleting_sweep_cuts_the_durability_calls`).

### The recovery benchmark measures a warm page cache

- **What happens:** `bench/recovery.py` builds a log, then starts it 5 times,
  each in a fresh child. Every start after the build finds the files in the
  page cache, so the times are the CPU work of reading and replaying, not
  the disk. A cold start widens the gap between a full read and a local one.
- **Watch out:** the working directory decides which `gregoreo` the child
  imports (`python -m` puts it first on `sys.path`, whatever `PYTHONPATH`
  says). Each JSON line names the file it imported; check it.
- **Where:** `bench/recovery.py`, ADR [0042](adr/0042-local-recovery.md)
  ("Measurements").

### Tests of damage older than the hot tail must use the full read

- **What happens:** a local start doesn't read segments older than the hot
  tail, so a test that damages one and expects a start to refuse passes
  nothing: the start succeeds. Such tests open with `full_read=True`
  (`open_full_read_store`), and helpers that list the whole log
  (`memory_events`, `disk_events`, `_logged` in `tests/test_quarantine.py`)
  read it fully. Where the local start behaves differently, a test pins
  that beside the full-read one. The `LiveAndRecovered` machine keeps a
  full read for its LSN-prefix check (`Seen`), because how a plain
  projection warms up depends on the start mode.
- **Where:** `tests/stores.py`, `tests/test_local_recovery.py`,
  `tests/test_quarantine.py`.

### Crash sweeps need a boundary before each roll, and at each deletion

- **What happens:** a start never rolls, so a crash after a batch is durable
  and before its roll restarts with the batch unrolled: the live store's
  state just before that roll. And one step can roll and then delete
  several segments, passing through valid states between. The manifest
  sweeps accept the model at each of those boundaries, not only before and
  after a step. They cannot tell an unrolled restart from one that rolled;
  `LocalEqualsFullRead` and
  `test_a_restart_after_facts_filled_the_segment_answers_as_live` hold "a
  start never rolls".
- **Where:** `tests/test_manifest_crashes.py` (`Models`).

### Snapshots and logs moved under tests that pinned them

- **What happens:** every snapshot grew (the manifest's count, a byte per
  series, 98 bytes per closed segment, 16 per held sample), and every TTL
  deletion now writes a fact. Tests that pinned byte offsets, LSNs or sizes
  broke. Derive offsets from the log (`_rolled` in
  `tests/test_tenant_log.py` reads them back from the medium), compare
  stores with and without retention after removing their `RetentionForced`
  records, and measure size limits again.
- **Also:** `TenantLog.delete_segment` refuses a segment still in the
  manifest, so a test deletes through `tests.stores.forget` or
  `delete_oldest`, which append the fact first; a reference log that keeps
  deleted segments (`KeepingLog`, `KeepAll`) overrides `_expected_file` or
  `_check_files`.
- **Values:** a snapshot keeps newest samples' IEEE bits, NaN payloads
  included, and `Snapshot.__eq__` is false for any NaN (NaN != NaN):
  compare value bits.
- **Where:** `tests/stores.py`, `tests/test_tenant_log.py`,
  `tests/test_snapshot_codec.py`.

### Some windows can only be reached by calling the store's internals

- **What happens:** the store rolls the registry before retention runs, so in
  its own flow no deletion lands between a series' new sample and the next
  roll. Tests of that window call `TimeSeriesStore._forget` directly (the
  real write-and-dispatch path). And a roll reads exactly one file: the
  new segment's own `recover`, which learns where the empty file ends;
  tests that count a roll's reads allow it.
- **Where:** `tests/test_eviction.py`
  (`test_old_newest_then_new_sample_then_delete_live_equals_restart`,
  `test_a_roll_reads_no_segment`).

### The committed corpora are anonymized, so four series' bits differ from a raw capture

- **What you might expect:** `bench/corpus/*.jsonl.zst` is exactly what
  Prometheus received from node_exporter.
- **What happens instead:** `python -m bench corpus anonymize` replaced host
  labels (`instance`, uname, DMI, MAC) and moved every timestamp by one
  constant so the first sample is at 2026-01-01T00:00:00Z. The values of
  `node_time_seconds`, `node_boot_time_seconds`, `process_start_time_seconds`
  and `go_memstats_last_gc_time_seconds` are wall-clock seconds, so they were
  shifted by the same offset: their float bits, and so how well they compress,
  differ slightly from a raw capture. Every other value, every delta between
  timestamps and every sample count is bit-identical.
- **Why it does not matter for bytes:** both databases are fed the same
  anonymized input, so the size comparison between them is fair; the absolute
  bytes per sample can differ a little from a raw capture of the same machine.
  The replay moves the corpus to "now" anyway, so the fixed epoch changes no
  measurement.
- **Where it does matter:** the read-back of VictoriaMetrics' samples. The
  committed corpora were shifted in binary float, which left
  `process_start_time_seconds` one ulp off its three decimals
  (1767225592.5640001), and VictoriaMetrics gave every one of those values
  back changed (4,200 and 4,496). The series was then repaired
  (`python -m bench corpus round`, `round_series`: back to three decimals,
  refused beyond 2 ulp, recorded in `meta.rounded`), and the re-run
  measured it: VictoriaMetrics now gives every value back bit for bit. So
  those differences were the shift's, not the database's. The report still
  counts differences in the shifted series apart (`WALL_CLOCK_SECONDS`):
  `node_time_seconds` and `go_memstats_last_gc_time_seconds` keep the
  binary shift's bits, and the lossy verdict rests on the other series.
  The anonymizer now shifts in decimal (next entry).
- **And the files are dated anyway:** they carry no identifier and no
  absolute time, but the commit that added them is dated, so the gaps'
  wall-clock times can be bounded from the repository's history.
- **Where:** `bench/corpus_anonymize.py`, `bench/corpus/README.md`, ADR
  [0041](adr/0041-codec-corpus.md) ("Measurements").

### A shift of a float value must be decimal, not a binary float add

- **What you might expect:** moving a wall-clock value by an offset is
  `value + offset_ms / 1000`.
- **What happens instead:** both the offset in seconds and the sum are
  rounded to binary, so a value with three decimals can come out with
  seventeen significant digits: 1797177592.564 moved back by
  29,951,991.999 s becomes 1767225600.5649998, not 1767225600.565 (the
  committed corpora held values such as 1767225592.5640001 this way, until
  repaired). The value now has digits no exporter wrote: it compresses
  worse, and a database that gives back a short decimal's double instead
  (VictoriaMetrics changed every such value; repaired to the short
  decimal, every one came back bit for bit) is blamed
  for "losing" digits the shift invented.
- **What to do:** add in decimal and round once:
  `float(Decimal(repr(value)) + Decimal(offset_ms) / 1000)`. `repr` is the
  shortest decimal that reads back as the same double, the offset in
  milliseconds is exact, and the sum fits `decimal`'s 28 digits, so a short
  decimal stays short. A whole-second offset with a binary add would also
  be exact, but only if the epoch dropped its milliseconds too.
- **Where:** `bench/corpus_anonymize.py` (`_shift_value`).

### The corpus comparison replays the samples at "now", not when they were recorded

- **What you might expect:** `python -m bench corpus compare` replays a
  corpus at its own timestamps (2026-01-01 for the committed ones).
- **What happens instead:** `corpus_compare.shift` moves every timestamp by
  one constant so the newest sample lands a minute before `now`, the wall
  clock floored to the hour, and both databases get the same shifted
  samples. A window that would cross the start of a UTC month moves back to
  end before it (VictoriaMetrics partitions by month, and two partitions
  would be another number). The report records `now` and where the newest
  sample landed.
- **Why:** gregoreo's TTL counts from the wall clock and would refuse
  samples as old as the recording (pinning `now` to the corpus' own end was
  tried and refused with 400s), and VictoriaMetrics' retention would drop
  them too. One constant keeps every delta and delta-of-delta.
- **The cost:** two runs in different hours write different absolute
  timestamps, so the `.col` total can differ by a few bytes (absolute times
  sit in headers and varints). Runs within one hour are byte-repeatable.
- **Where:** `bench/corpus_compare.py`, ADR [0041](adr/0041-codec-corpus.md).

### Both sides of the corpus comparison divide by the samples sent, not by what they stored

- **What you might expect:** VictoriaMetrics' bytes per sample is its
  storage size over its own `vm_rows`, as its sizing guide computes it.
- **What happens instead:** both headlines divide by the corpus' sample
  count, the samples sent. `vm_rows` is printed beside it (`VM rows vs
  sent`), and gregoreo's run fails unless its `.col` indexes count exactly
  the corpus' samples.
- **Why:** a database that dropped or merged rows would look cheaper per
  stored row. The question is what it costs to keep this input; the same
  denominator on both sides answers it. On the committed corpora the two
  agree (VictoriaMetrics stores every row sent), so today the choice
  changes no number, only what a future difference would mean.
- **Where:** `bench/corpus_compare.py` (`render`, `measure_gregoreo`), ADR
  [0041](adr/0041-codec-corpus.md).

### The committed 15 s corpus has two holes in every series, from a sleeping laptop

- **What you might expect:** a 17.5-hour recording at 15 s spans 17.5
  hours, with a sample every 15 s.
- **What happens instead:** `node-15s.jsonl.zst` spans 18 h 23 min, and
  every series has the same two holes (about 38 and 16 minutes, listed in
  `meta.gaps`), where the recording machine slept. The count is still
  complete, 4,200 samples a series: the collector's duration runs on a
  monotonic clock, which stops while the machine sleeps.
- **Why it is kept:** a gap is real data (a restarted Prometheus leaves
  one), both databases get the same gaps, and it costs each codec two
  irregular delta-of-delta steps per series among 4,200 regular ones.
- **Where:** [`bench/corpus/README.md`](../bench/corpus/README.md), ADR
  [0041](adr/0041-codec-corpus.md).

### The corpus comparison heads with the full segments, not every segment

- **What you might expect:** `CORPUS.md`'s figures for a target cover every
  segment the replay made.
- **What happens instead:** the headline columns cover the full segments
  only, every segment but the last, and the all-segments columns sit beside
  them. The last segment is the only one cut by the corpus' end rather than
  by the segment size: at a target of 4,096 a committed corpus (4,200 or
  4,496 samples a series) leaves a last segment of 112 or 408 a series, and
  its small blocks would pass for the 4,096 the target asked for. The cut
  is made at measurement, so no corpus has to be cut to a multiple of a
  target; with a single segment the row says there is no full one.
- **Where:** `bench/corpus_compare.py` (`GregoreoRow`, `gregoreo_row`), ADR
  [0041](adr/0041-codec-corpus.md) ("Measurements").

### VictoriaMetrics gives some values back changed, so the byte comparison is lossless against lossy

- **What you might expect:** both databases in the corpus comparison give
  back exactly the floats they were sent, so their bytes per sample compare
  like for like.
- **What happens instead:** the read-back exports every sample from
  VictoriaMetrics and compares it bitwise with the corpus. Outside the
  series the anonymization shifted, 1.5 to 1.6% of the node_exporter values
  come back changed (43,660 of 2,692,200 at 15 s), all in series with many
  significant digits (accumulated seconds counters,
  `node_timex_frequency_adjustment_ratio`), by at most about one part in
  10^12. Timestamps all come back exactly. gregoreo's `.col` gives back
  every bit (its builder checks).
- **What it means:** the 2.3 times more bytes gregoreo stores is lossless
  storage set against lossy storage; how much of VictoriaMetrics' smaller
  size the rounding buys is not measured. Splitting timestamp bytes from
  value bytes on each side would tell where its advantage comes from.
- **What the read-back cannot see:** the JSON export writes every NaN as
  `null` and -0.0 as `0`, so a NaN payload (a stale marker against a plain
  NaN) and the sign of zero are counted as unchecked. The committed corpora
  hold neither.
- **Where:** `bench/corpus_compare.py` (`read_back`), ADR
  [0041](adr/0041-codec-corpus.md) ("Measurements").
