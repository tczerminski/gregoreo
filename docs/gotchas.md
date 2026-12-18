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
- **Also:** added back with an identical definition, it gets the same identity
  again: the name and the hash of the definition are the same. Only its
  memory starts fresh.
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

### A check's `evaluate` runs twice per sample live, once on replay

- **You might expect:** each sample evaluated once by each check that
  tracks its series.
- **What happens:** live, a check decides each sample twice: once on the
  side before the batch is written (`Deciding`, through its `CheckBatch`),
  so the decisions go into the sample's record, and once in `apply`, after
  the record is durable. Replay evaluates once. A NaN, or a series the
  check doesn't track, reaches no `evaluate` either way.
- **Why:** the check may change only once the record is durable, and its
  decisions must be in that record. Options were a second record for the
  decisions (one more sync per batch, and a crash between the two leaves
  samples without them) or committing the tentative state (a second path
  that changes a check). A constant factor in the reference; counted as
  operations, never timed.
- **Where:** `gregoreo/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A check that raises only while deciding is quarantined at that sample

- **You might expect:** a check is quarantined only when its `apply` raises.
- **What happens:** a check whose tentative `decide` raises at a sample
  records nothing from that sample on in its batch, and once the sample is
  durable it is quarantined there, its fact naming the sample, as if
  `apply` had raised. Its decisions recorded for earlier samples of the
  batch stay. If the log refuses that sample, nothing is quarantined and
  the check decides the batch's later samples again: nothing of it
  happened.
- **Why:** the earlier decisions came from a state still trusted, and a
  replay reproduces them, then stops the check at the same sample.
- **Where:** `Deciding` in `gregoreo/application/deciding.py`,
  `append_batch` in `gregoreo/application/store.py`.

### A WAL can hold decisions the audit never shows

- **You might expect:** every recorded `SeriesPhaseChanged` and
  `AlertChanged` in the WAL to be in the audit too.
- **What happens:** a check whose `apply` raises at a sample is quarantined
  there, but its decisions for that sample and the batch's later ones
  were decided before the write and are durable already. They stay in the WAL, *inert*:
  not compared, not audited, given to no projection, live and after a
  restart alike. The audit and the explorer keep the check's alerts as the
  quarantine froze them.
- **Why:** a quarantined check is frozen; an audit that said its alert
  resolved would contradict the store, which holds it firing. Only a check
  whose tentative side and `apply` disagree gets here, which the check
  contract forbids.
- **Where:** `inert` in `gregoreo/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A check whose replay decides other than the log recorded is quarantined

- **You might expect:** a replay rebuilds a check's decisions and goes on.
- **What happens:** replay holds every sample's recorded decisions to what
  the check decides again, in order (`DecisionLedger`). At the first
  difference the check is quarantined at that sample's LSN with a
  `DecisionMismatch` (`recorded … / recomputed …`), and the start writes
  its fact; the other checks go on. A release that changes what `evaluate`
  decides without changing the check's definition (and so its identity)
  does exactly that, at the first sample it decides differently, unless
  it bumps `EVALUATION_SEMANTICS` (next entries). `gregoreo verify`
  reports it and exits 0.
- **Why:** a check that doesn't reproduce its own record can't be trusted;
  one such check is its own problem, not the shard's.
- **Where:** `mismatched` in `gregoreo/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A mismatch's own recorded decisions are audited, an apply raise's are not

- **You might expect:** a quarantined check's decisions at the sample it
  was quarantined at treated alike, whatever quarantined it.
- **What happens:** at the sample of a `DecisionMismatch`, the recorded
  decisions stay in the audit: they are what ran live, and may have gone
  out. At the sample where `apply` raised, they are inert: the check broke
  on that sample. Later samples' decisions are inert either way.
- **Where:** `inert` in `gregoreo/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### An environmental error and a crash before its fact can quarantine at the next start

- **You might expect:** an error that doesn't repeat, with no fact written,
  to leave no trace (ADR 0038).
- **What happens:** when the error hit the check while it decided the
  sample too (an out of memory in `evaluate`), the sample's record holds
  none of its decisions there. The next start's clean replay decides
  them, so it quarantines the check at that sample as a
  `DecisionMismatch` (`recorded nothing / recomputed …`) and writes the
  fact. If only `apply` hit it, replay reproduces the record and nothing
  is written.
- **Where:** ADR [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A check coming back is held to the record only from its config on

- **You might expect:** every applied identity's replayed decisions are
  compared with the recorded ones.
- **What happens:** an identity a `ConfigApplied` left out and a later one
  brought back (or whose quarantine a `ConfigApplied` closed) warms up over
  the hot tail and may decide where the record holds nothing of it. Its
  decisions are compared only past the last `ConfigApplied` that left it
  out. A check warming up, held until its snapshot, before the hot tail or
  quarantined is not compared at all.
- **Where:** `compared` in `gregoreo/application/deciding.py`.

### The replay comparison sees the active segment only, and a quarantine has no re-arm

- **You might expect:** a start, or `gregoreo verify`'s full read, to hold
  the whole retained log's decisions to what the checks decide again.
- **What happens:** only the decisions from the newest snapshot on are
  compared. A check with a snapshot section sits out until it; any other
  check is not applied before it. A changed `evaluate` that differs only
  on samples behind the newest snapshot is never seen, and after the next
  roll nothing can see it. A check that was quarantined stays so when the
  fixed release starts: there is no re-arm. The way back is to remove it
  from the config and restart, then add it back and restart. Its alerts
  are closed by `CheckRemoved`, it warms up over the hot tail as a new
  check, and its firing alerts are announced again.
- **Why:** a start trusts the snapshot and replays the hot tail (ADR
  0042); the comparison runs where replay runs. The release test is the
  suite's own: every fixture log replayed, none quarantined.
- **Where:** `DecisionLedger` and `compared` in
  `gregoreo/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A release that bumps `EVALUATION_SEMANTICS` announces every firing alert again

- **You might expect:** a release that changes no config to leave every
  check's identity as it was.
- **What happens:** `"semantics"` is part of every threshold check's
  definition, so a bump gives every check a new identity. The start's
  `ConfigApplied` removes the old ones (their alerts closed by
  `CheckRemoved`) and adds the new: each warms up over the hot tail, and
  its firing alerts are announced again. Nothing is quarantined.
- **Why:** the other way, every check would meet its own recorded
  decisions, decided by the old code, and be quarantined for a
  `DecisionMismatch`: the whole fleet at once, with no re-arm.
- **Where:** `EVALUATION_SEMANTICS` in
  `gregoreo/domain/checks/threshold.py`, ADR
  [0056](adr/0056-evaluation-semantics-number.md).

### A check built before `EVALUATION_SEMANTICS` changes keeps its identity

- **You might expect:** a check's identity to follow the semantics number
  at every read, as `definition()` reads the constant when called.
- **What happens:** the version is computed once per check, when first
  asked, and kept. A test that patches the constant gets the new identity
  only from checks built after the patch; one built before keeps the old.
- **Why:** the number belongs to the release and never changes within a
  process. Hashing the definition at every read (a JSON dump and a
  SHA-256, about 4 µs) was done about 3K + 2R times per sample, K checks
  configured and R routed.
- **Where:** `SeriesCheck.version` in `gregoreo/domain/checks/base.py`,
  `tests/test_evaluation_semantics.py`.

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

### An older data directory is refused by the audit's format number

- **You might expect:** an older directory refused by its snapshot's
  number, the format that changed.
- **What happens:** a start, `gregoreo verify` and the audit's follower
  each refuse it with `audit format version` in the message, and leave
  every file as found, the torn tail and a lagging catalog included. A
  start reads `audit.log`'s header before any snapshot; the follower reads
  nothing else.
- **Why:** an older audit holds entries the newer rules call damage (an
  alert transition with no phase entry before it), so it is refused by
  its number before it is scanned, never as corrupt.
- **Where:** `decode_audit_header` in
  `gregoreo/infrastructure/audit_codec.py`, ADR
  [0031](adr/0031-audit-log.md), "Amendment: a format number".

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
  Since decisions are entries of their sample's record the snapshot is
  version 6, and a version-5 log is refused ("unknown snapshot version 5"),
  though no section of the snapshot changed: read without the number, such
  a log would replay with every decision decided but not recorded.
- **What to do:** start such a tenant from an empty data directory.
- **Where:** `snapshot_codec._VERSION`, ADR [0042](adr/0042-local-recovery.md)
  ("Older logs are refused").

### A decision entry read alone trusts its `BACK`

- **You might expect:** every decoder of a decision entry checks that its
  `BACK` lands on its sample.
- **What happens:** only `decode_record`, which has the whole record, checks
  it. `decode_entry` reads one entry without its neighbours (as a `.col`
  stores non-sample entries), so a `BACK` one byte off decodes, to a cause
  one byte off. The pairing there is guarded by the `.col`'s physical hash
  and `expand`'s chain hash instead. The one check it makes of `BACK` is
  that the cause is not before the log's start (`lsn - BACK >= 0`).
- **Where:** `event_log.decode_entry`, `decision_codec.py`.

### A `.col`'s items are checked at their real LSNs, even by `expand`

- **You might expect:** `expand` can check a non-sample item of RECORDS at
  any LSN, since it rebuilds the record's bytes and the chain hash checks
  the LSNs afterwards.
- **What happens:** it tracks the LSN of every rebuilt record through the
  frame, as `skim` does, and checks each item at the LSN its entry has in
  the segment. A decision read alone is refused when its cause, `lsn -
  BACK`, would be before LSN 0, so checked at a placeholder (such as
  `HEADER_SIZE`) every decision, `BACK` 25 or more, would be refused.
- **Why:** an item is read through `decode_entry`, the one reader of an
  entry alone, so `skim` and `expand` refuse the same items.
- **Where:** `compacted._expand`, `compacted._non_sample`.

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

### A phase entry's series is not in its bytes

- **You might expect:** `PhaseEntry.series` written in the audit body, as
  its other fields are.
- **What happens:** the body holds the series' labels once, in its cause:
  the sample's labels or the dropped series'. `PhaseEntry` refuses a
  `series` different from them (`ValueError`), so an entry built with
  another one can't be encoded, and a decoded one always has its cause's.
- **Why:** one encoding per fact. Two copies of the labels would be 20 to
  200 bytes more per edge, and a body whose copies disagree would decode
  to an entry that encodes back to other bytes.
- **Where:** `PhaseEntry` in `gregoreo/domain/audit.py`,
  `encode_phase_body` in `gregoreo/infrastructure/phase_entry_codec.py`.

### A sample's unit can be too big for a record, though the sample fits

- **You might expect:** a sample whose definition fits a record is
  written.
- **What happens:** a sample's decisions are part of its unit, and a unit
  never spans records. A new series with very long labels that fires at
  once (its definition, the sample, the phase change and an alert change
  naming a long group) can pass 64 KiB: the sample is refused as
  unencodable, and nothing of it is written or decided. The same series'
  next sample, deciding nothing, fits.
- **Where:** `encode_events` in `gregoreo/infrastructure/event_log.py`,
  `admit` in `gregoreo/application/admission.py`.

### A dropped series' phase closing is in the audit, not in the WAL

- **You might expect:** every `SeriesPhaseChanged` the audit holds to be an
  entry of the WAL.
- **What happens:** only a sample's decisions are recorded. A drop's
  closings (`cause = series_dropped`), like its alert closings, are derived
  at the drop's LSN, audited in the drop's write, and derived again by a
  start that lost that write.
- **Where:** `closings` in `gregoreo/application/deciding.py`, ADR
  [0049](adr/0049-decisions-are-facts-in-the-wal.md).

### A sample's decisions are ordered by the identity string, not by name

- **You might expect:** check `a`'s decisions before check `a-b`'s, as
  the names sort.
- **What happens:** the WAL and the audit both order them by the identity
  as one string, `check@version`, and `"a-b@…" < "a@…"`, since `-` sorts
  before `@`. Sorting by the tuple `(check, version)` gives the other
  order, which both logs refuse.
- **Why:** one order in both logs, so every reader has one comparator.
- **Where:** `CanonicalOrder` in `gregoreo/infrastructure/decision_codec.py`,
  `audit_order` in `gregoreo/application/deciding.py`.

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
  | 0 | the log checks out; stdout: `verified N segments, LSN [START, END)`, followed without `--config` by `; check sections checked at the codec level only (no --config)`; with `--config`, one more line per check its replay quarantined: `<identity> quarantined at LSN <n>: <error type>: <message>` (a `DecisionMismatch` too: a check's problem, not damage) |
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

### An episode's strip places configs and quarantines at a data time they don't carry

- **You might expect:** each fact on an episode's time strip at its own time.
- **What happens:** the strip's axis is the chart's, data time. A config, a
  delivery or a removal carries wall time (or none), so it is placed at the
  data time of the last data-clocked fact before it in audit order; a
  quarantine at its failing sample's time, or at that place when it is
  later. Such a mark is drawn with a dashed tick, and its title says
  "placed …" beside its own time and clock; a quarantine's also names its
  failing sample (labels, value, `at <ms>`).
  A version change made while no sample arrived is then zero data-time wide
  (drawn 1 px), and so is a quarantine the check's removal ended at once.
- **A failing sample from another group:** it may come from a producer a
  day behind this episode's. The quarantined segment then starts where
  this episode's last decision was, not a day back (where it was not even
  firing), so a firing segment can be zero wide. The other way round is not clamped: a
  quarantine by a producer a day ahead is placed a day ahead, and a
  decision after a re-arm, at its own (earlier) data time, is drawn before
  it. A data-time fact keeps its own time on purpose: a PENDING decided
  before the FIRING that opened the episode is drawn before the opening.
- **Why:** data time can lie far from wall time (a backfill, a skewed
  producer); plotting both on one axis would put a config hours away from
  the decisions it changed. Audit order is the truth about order.
- **Where:** `gregoreo/application/strips.py` (module docstring).

### A row's history strip is by LSN, not by time

- **You might expect:** a check's history over hours, like the mockup.
- **What happens:** a row strip's x axis is the LSN, shared by every row of
  the page. Busy periods (many samples) are wide, quiet ones narrow.
- **Why:** it mixes configs and quarantines (wall time) with decisions (data
  time); only the LSN orders them all truly.
- **Where:** `history_spans` in `gregoreo/application/strips.py`,
  `gregoreo/application/row_strips.py`.

### An open episode's chart ends at the newest sample, not now

- **You might expect:** a chart of an open alert to end at the present.
- **What happens:** it ends at the newest sample time `query` has folded
  (`SeriesCache.newest`), or five minutes past the episode's newest fact if
  that is later. On backfilled data a year old, "now" would squeeze every
  point into the chart's first pixel. A closed episode ends five minutes
  past its closing; one closed by a config or a removal (no data time) five
  minutes past the newest data time its facts reach.
- **Why:** the axis is data time; the wall clock is another clock. The
  newest sample of the whole log is the closest data-time "now" there is.
- **Where:** `chart_window` in `gregoreo/application/chart.py`.

### Two clocks on one page are labelled, never merged

- **You might expect:** one timeline of everything, in time order, on an
  alert's or the shard's page.
- **What happens:** every time on screen says its clock: `10:42:00 UTC
  data` (the sample's own time) or `10:42:05 UTC wall` (the writer's, when
  it wrote the fact), each with an icon and the whole ISO time in its title. Lists
  stay in audit order (LSN); nothing sorts a data time against a wall
  time.
- **Why:** the two clocks can lie a year apart on a backfilled shard (the
  board's own test store does this). A list sorted by "time" across both,
  or a time shown without its clock, reads as one timeline and puts a
  config applied today before samples written for last year.
- **Where:** `time_html` in `gregoreo/application/page_parts.py`; a test
  reads every `<time>` and every visible run for an unlabelled time.

### The server renders every time in UTC; the page shows local time

- **You might expect:** the HTML the server sends to hold the times a
  reader sees, in the reader's zone.
- **What happens:** the server renders every time in UTC, labelled
  (`10:40:00 UTC data`, the ISO time in `datetime`), and the zone toggle
  `hidden`. `static/zone.js` then says each time again in the zone the
  reader chose, local by default (`11:40:00 UTC+01:00 data`), and the
  chart's axis labels with it. A test, `curl` or a page with scripts off
  sees UTC; a browser sees local time. The server places the axis' labels
  with room for a date any zone's midnight could add, so a chart's ticks
  may merge where UTC's labels alone would fit.
- **Why:** a stream's delta is one render for every page that follows the
  stream, and must equal the page's own render byte for byte: a time in
  the reader's zone would make it one render per reader. A page with no
  script must still read right, so the server's UTC says it is UTC.
- **Where:** `time_html` and `ZONE_TOGGLE` in
  `gregoreo/application/page_parts.py`, `_labels` in
  `gregoreo/application/chart_text.py`, and
  `gregoreo/infrastructure/static/zone.js`; ADR 0055.

### An alert page's chart is fitted to the episode; the API's window is wider

- **You might expect:** the alert page to draw the window `/api/series`
  answers (five minutes of lead, five minutes past the closing).
- **What happens:** the page fits it to the episode: a lead-in back to the
  last sample at or below the threshold (where the wait began), and at
  least half the episode and a second; a tail of half the episode (a
  second at least) past the closing; an open episode's to the newest
  sample. The API keeps its window, and the marble diagram folds the
  API's samples, which reach further back.
- **Why:** a five-second episode in a ten-minute window is a sliver a few
  pixels wide, and the samples that decided it are one dot. Fitted, the
  episode fills the chart and the lead-in shows what came before.
- **Where:** `fitted` in `gregoreo/application/alert_page.py`.

### A marble diagram starts at the last OK sample, not at the series' first

- **You might expect:** an alert page's marble diagram to replay the series
  from its first sample, as the docs' engine does.
- **What happens:** it folds the check's machine from the last sample at
  or below the threshold before the opening (or the last above it before
  the resolving), whose state is known without the series' history: OK
  (FIRING) with no window. That sample's own notification is the decision
  recorded at its time, if any: on a flapping series it is the closing of
  the episode before, linked to its fact. A test holds the rows equal to
  the engine's over the series' every sample.
- **Under a `Duration` debounce** the chart's answer reaches back only the
  debounce's span, which starts one sample into the wait: the page reads
  one more window as long before it (`chart.lead_window`,
  `LiveShard.lead_in`) for the diagram, and the chart's answer stays as it
  is. A fold that still starts inside the wait (the samples read begin
  after it) is not drawn at all: its edge would say PEND where the audit
  says FIRING, and the section says "no opening diagram" instead.
- **Why:** a replay from the first sample reads the series' whole history
  for every page view.
- **Where:** `fold`, `_start` and `diagrams` (the honesty guard) in
  `gregoreo/application/marbles.py`.

### A row's history strip shows each column's worst state, not every flap

- **You might expect:** a check row's strip to draw every episode, so
  counting its red segments counts its flaps.
- **What happens:** the strip is bucketed: at most 63 columns over the
  page's shared axis, each the worst state of its LSNs (quarantined, then
  firing, then ok, then dead), and a 12-unit cap at the end in the state
  now. A check that flapped 240 times in a stretch shows that stretch red
  throughout. Every row of a page shares one axis, so a row that began
  later starts with dead columns (no config ran it yet). On the status
  page the axis ends just past the checks' newest fact, not at the
  header's LSN: an entry that touches no check (a leader change, a
  compaction) moves no strip. The strip fills its cell, stretched, so it
  carries no glyph: the state is its colour, its height (taller is worse)
  and its title.
- **Why:** a segment per span grew the checks section without bound (342 KB
  at 240 flaps, re-sent with every decision), and the state now was a
  sliver at the end. Bucketed, a row is at most 64 segments; the check's
  page lists every episode.
- **Where:** `row_strip`, `columns` and `shared_axis` in
  `gregoreo/application/row_strips.py`.

### A page's column count follows the screen, and a column needs `min-width: 0`

- **You might expect:** a breakpoint to decide how many columns a page has
  (two from some width), and a grid column never to grow wider than its
  share of the screen.
- **What happens:** each group of sections (`.columns`) and the alert page's
  `.cards` is `repeat(auto-fit, minmax(min(100%, N), 1fr))`: as many
  columns as fit at N px each (600 for a group, 240 for a card), one on a
  phone, and no media query involved. `min(100%, N)` keeps the one track
  of a screen narrower than N at the box's width; a plain `minmax(600px, …)`
  scrolls a phone sideways. A grid item's `min-width` is `auto` (its
  content's width) by default, so one long line in a `<pre>` widens its
  column past the screen: `.column` sets `min-width: 0`. The side gutter
  grows from 24 px to 48 px (`clamp`) only from 720 px; a phone's stays
  16 px, the width its chart and diagrams are drawn for.
- **Where:** `.columns`, `.column` and `.cards` in
  `gregoreo/infrastructure/static/shard.css`; the groups in
  `status_page` (`fragments.py`), `check_page` (`pages.py`) and `diagrams`
  (`marbles.py`); `tests/test_page_layout.py`.

### An SVG with a viewBox scales its text with the screen

- **You might expect:** a chart drawn with an 11-unit font to show 11 px
  text, and `width="100%"` to make it wider on a wider screen.
- **What happens:** an SVG with a viewBox and a box width scales everything
  in it, text, dots and strokes, by box width over viewBox width, and keeps
  its aspect, so its height grows too. The alert chart, laid out 800 wide
  and 220 tall, was about 650 px tall at 2560 px, with 32 px text.
  `preserveAspectRatio="none"` alone fixes the height but stretches the
  text sideways and turns dots into ellipses.
- **What the page does:** the chart and the episode's strip are two SVGs.
  The outer one has no viewBox, a 100 % width and a height in px: it is
  drawn in the page's pixels, and every `text`, `use` and `circle` is in
  it, its x a percentage of the width and its y in px. Inside it, a
  stretched SVG (the viewBox, `preserveAspectRatio="none"`, 100 % × 100 %)
  holds the rects, lines and series. Its strokes are
  `vector-effect: non-scaling-stroke`; otherwise a 1.5 px line would be
  4.5 px wide when stretched three times. A pattern stretches too (its 45°
  stripes lean flat), so whatever is hatched (PENDING, RESOLVING, a version
  whose definition was not recorded, the no-samples band) is drawn in the
  outer SVG, its x and width in %, its tile in user space. A label's
  offset from its dot is in layout units, so it stretches a little with
  the plot.
- **Testing lesson:** a font-size attribute says nothing about the drawn
  size; a test must check that no ancestor up to the picture has a
  viewBox (`tests/test_page_layout.py`).
- **Where:** `share` and `stretched` in `gregoreo/application/svg_parts.py`,
  `chart_svg` in `gregoreo/application/svg.py`, `episode_strip` in
  `gregoreo/application/strips.py`, and the `vector-effect` rule in
  `gregoreo/infrastructure/static/shard.css`.

### An icon's anchor is its centre in a stretched picture

- **You might expect:** an event icon placed at `x = fact − w/2` (its left
  edge) as a share of the strip's width to stay centred on its fact.
- **What happens:** the share stretches with the picture and the icon's
  width (11 px) does not. Placed by its left edge, its centre misses the
  fact by w/2 × (stretch − 1) px: about 11 px when an 800-unit strip is
  shown 2400 px wide. A nudge that keeps two icons at one time apart,
  written as a share, grows the same way: 11 units drawn as 33 px.
- **What the strip does:** an icon is placed in two parts. A nested
  `<svg x="P%" overflow="visible">`, with no viewBox, is the fact's x, a
  share of the width. The `<use>` inside it is offset in px: −w/2 plus its
  nudge. The dashed wall tick sits at the same offset + w/2. The nudges
  are worked out in px at the least scale the strip is shown at
  (`LEAST_SCALE`, 672 / 800). Wider, facts only move apart and an icon
  only moves away from the right edge, so what neither overprints nor
  clips there holds at every width.
- **Testing lesson:** a position read as one number in layout units can't
  tell an anchor from an offset; the tests read `(share, px offset)`
  (`placement` in `tests/board_tools.py`) and check every scale from
  672 / 800 to 3.
- **Where:** `episode_strip` and `LEAST_SCALE` in
  `gregoreo/application/strips.py`.

### A narrow range gets coarse y ticks, one axis in one form

- **You might expect:** a chart's y ticks to be as fine as its range, so
  a `fired` at 0.8984375 under a threshold of 0.9 reads against ticks such
  as 0.8985 and 0.899.
- **What happens:** the ticks are the finest round step whose numbers fit
  the gutter in four characters, in one form for the whole axis: every
  number written whole, or every one with one SI prefix (`0` stands in
  any). Around that `fired`, a step of 0.001 reads `899m` and `900m`, and
  the y range grows to them; the threshold's tick reads `900m` while its
  label says `> 0.9`. Whole is tried first (`0 0.5 1`), then a prefix:
  `1.5G 1.6G`, `9k 10k 11k`, `120µ 125µ 130µ`. A value beyond about 1e18
  or under 1e-12 gets no tick.
- **Why:** the gutter is 40 units at every width, the strip's too, so a
  chart and its strip start their time at one x; `0.8985` ran past a
  phone's picture. A tick never rounds its value (it is its gridline's),
  so the step coarsens instead. Two forms on one axis (`899m` beside
  `0.9`, `9000` beside `10k`) read as two units. The exact value is in the dot's title
  and the point's label.
- **Where:** `round_ticks` in `gregoreo/application/svg.py`.

### An open alert's line can stop mid-chart

- **You might expect:** an open alert's series line to reach the chart's
  right edge.
- **What happens:** an open episode's chart runs to the newest sample the
  log holds (any series'); a series that went quiet before that ends where
  its own samples do. The chart says so: a muted `last sample HH:MM:SS
  data` at the line's end, and a hatched band from there to the edge.
- **Why:** cutting the window at the series' own last sample would hide how
  long the alert has stayed open since; drawing the line on would invent
  samples.
- **Where:** `_no_samples` in `gregoreo/application/svg.py`; the label is
  centred on the line's end, slid along to stand over the plot: ending
  there, on a phone's chart it ran over the y ticks.

### A chart's axis tick can stand for several times

- **You might expect:** one tick on an alert chart's time axis per
  decision dot, each labelled with its dot's time.
- **What happens:** dots whose labels would overprint each other (a flap,
  a second apart; on a phone, a minute apart) share one tick. It says its
  earliest decision's time, at that decision's place; its title lists
  every time, whole (ISO), and its `data-times` holds them in ms. Merged
  with the chart's start or end, it still says the decision, so the axis
  may have no label at its start or end; only a tick holding no decision
  says the start's or the end's time. The date is on the first tick and
  on a tick where the day changes, by the time each says.
  On a phone, a chart across midnight may be one label, the later day's,
  the earlier day named only in the tooltips. With three or more dots the
  greedy merge (first crossing first) may label fewer decisions than a
  best layout would, and its work grows with the square of the dots;
  both are deferred until more point facts reach the axis (today an
  episode has at most two dots).
- **Why:** a dropped label would leave its time on no tick, and a second
  row of labels has no room on a phone's chart. A decision is what the
  axis is for; a tick that said the start hid `fired`, 3 s after it, at
  every width.
- **Where:** `axis_ticks` in `gregoreo/application/chart_text.py`.

### An alert of a quarantined check reads firing, and a closed one closed

- **You might expect:** an alert a quarantine holds to show a state of its
  own ("frozen"), and a closed episode to show "resolved", or ok in green.
- **What happens:** the alert's badge is `firing`, and a yellow
  `quarantined` badge stands beside its check's name (the open-alert row's
  name cell, the alert page's crumb to the check); `/status` counts it as "1 open alert
  quarantined", and its evidence says `quarantined_since`. A closed
  episode's badge is a muted outline, `closed · <cause>` (`sample`,
  `series_dropped` or `removed`), whatever closed it.
- **Why:** an alert is ok or firing, never anything else (ADR 0028). A
  quarantine changes the check, not the alert: nothing decides for it, so
  it is still firing, and the check's state (`quarantined`) says why. A
  closing by a removal or a dropped series is no "all is well", so it
  takes no green.
- **Where:** [ADR 0061](adr/0061-one-word-per-state-one-colour-per-word.md);
  `alert_cards.episode_badges`, `fragments.open_alerts`.

### The marble diagram is the one place a phase is in capitals

- **You might expect:** every state word on a page in lowercase, as the
  domain spells it.
- **What happens:** a marble diagram's columns still carry the docs'
  phase codes (`OK`, `PEND`, `FIRE`, `RESOLV`) in `data-phase`, and its
  legend shows each code it uses beside its word (`PEND pending`). Its
  edge label and its columns' tooltips say the domain's word.
- **Why:** the codes are docs/checks.md's notation, whose diagrams run as
  tests; the page's diagram is held equal to them. The legend explains the
  codes, so they are no second vocabulary.
- **Where:** `gregoreo/application/marbles.py` (`legend`), ADR 0061.

### The palette's values are derived, so a new colour is not picked by eye

- **You might expect:** to add or adjust a colour by editing a hex value.
- **What happens:** tests/test_palette.py holds the rule, not the values:
  shard.css's `:root` equals the Python palette token for token, the
  neutrals are one hue on a rising ramp, and the six semantic hues share
  one OKLCH lightness and chroma (the version hues theirs). A hex tuned by
  eye fails it, and a new semantic hue starts at L 0.76, C 0.12 at its own
  hue. firing's red is softer than before (C 0.12, was 0.18) for this.
  A colour written in a shard.css rule outside `:root` fails too, a
  banner's ground included: it is a token, a tint of its state's hue.
- **Why:** so no meaning is louder than another by accident.
- **Where:** `gregoreo/application/svg_parts.py` (its derivation table),
  ADR 0061.

### A decision dot's word names the state it enters, not its edge

- **You might expect:** a dot's past-tense word (`fired`, `closed`) to name
  the edge it decided.
- **What happens:** the word is looked up by the state the decision
  enters (`DECISION_WORDS`). For every edge recorded today, OK to FIRING
  and back, that is the edge's past tense. A RESOLVING to FIRING dot, an
  aborted resolve, would read `fired`, though nothing fired, and a pending
  to ok dot `closed`.
- **Why:** an alert transition is only OK to FIRING or back until phase
  facts are in the log; keying the word by both states waits for them.
- **Where:** `DECISION_WORDS` in `gregoreo/application/svg.py`.

### "Newer facts" can show for a fact of the whole check, or one the page holds

- **You might expect:** an open episode's page to show "newer facts ·
  reload" only when that episode got a new fact.
- **What happens:** it shows for a fact of the page's episode (a decision,
  a failing delivery or a delivery of its group) and for a fact of every
  episode of its check, which names no group: a removal, a quarantine, a
  delivery of a removed check's closing. It can also show for a fact the
  page already holds, when that fact was folded between the page's
  stream position and its evidence read. An HA leader change or a
  restored delivery, which join an open episode's facts but name no
  check, does not show it, and neither does a config.
- **Why:** a delta names each fact's check (`data-fact-check`) and, for a
  fact of one episode, its group key (`data-fact-group`), which with the
  check names the episode; matching on the check alone lit a per-host
  check's page for every host's fact. The position is taken before the
  evidence is read, so a fact in between is sent again (one reload too
  many) rather than lost (a stale page with no sign).
- **Where:** `_fact_episodes` and `_fact_marker` in
  `gregoreo/application/fragments.py`, `_episode_page` in
  `gregoreo/infrastructure/query_http.py`, `static/shard.js`.

### `hx-swap="none"` still runs a message's out-of-band swaps

- **You might expect:** an element that takes a stream's message with
  `sse-swap="delta" hx-swap="none"` to swap nothing into the page.
- **What happens:** `hx-swap="none"` stops only the main swap. htmx still
  runs every `hx-swap-oob` element in the message. A delta is the status
  page's: its trim carries `<li hx-swap-oob="delete" id="f-<lsn>-<index>">` for
  the rows the shard timeline pushed out, and an alert page's episode
  timeline uses the same `f-<lsn>-<index>` ids, so an open alert's page lost a
  fact row (a delivery failing, the who knows card's evidence) once 50
  newer facts arrived. The page only listens: an element with
  `hx-trigger="sse:delta"` and no request attribute (`hx-get` and the
  like) gets the message as events (`sse:delta`, then `htmx:sseMessage`,
  whose detail is the message), and the SSE extension hands it to no
  swap.
- **Testing lesson:** the node harness runs no htmx, so "the script changes
  nothing else" held for the script while the page still swapped. The
  harness now follows the SSE extension's two paths (`registerSSE`): an
  `sse-swap` element's message is a swap, an `hx-trigger` one's only
  events, and a test asserts no swap on an alert page.
- **Where:** `episode_page` in `gregoreo/application/alert_page.py`,
  `static/sse.js` (`registerSSE`), `tests/js/chart_harness.js`.

### An event icon can stand a few pixels off its time

- **You might expect:** each event icon under the strip centred exactly
  on its time.
- **What happens:** a decision and its delivery share a time (a delivery is
  placed at its decision); their icons would print one over the other.
  The later one, in time order and then audit order, is nudged right by
  an icon's width (11 units), and so on along a run of them; a run that
  would pass the strip's right edge is nudged left from it instead, its
  last icon ending at the edge, so icons before a run's time can stand
  early. A wall-clock mark's dashed tick stands under its icon's centre,
  not at its time. Each title still says its LSN and its clock. A run so
  long that, pushed left from the right edge, it would pass the left edge
  too (more marks than the strip's width over an icon's) is not handled:
  no real episode reaches it, since a mark is a decision, a delivery or a
  problem fact of one episode.
- **Why:** one merged mark would give a timed decision and a placed
  delivery one title and one dashed tick; nudging keeps one mark per fact.
- **Where:** `episode_strip` in `gregoreo/application/strips.py`.

### The shard timeline shows only the shard's own facts

- **You might expect:** every audit entry on the status page.
- **What happens:** it lists facts that belong to no one check or alert (HA,
  delivery failing and restored, drops, retention, compaction, a config
  that changes no check). A transition or a quarantine is on its check's
  page and card. The list holds the newest 50; "older" loads the next 50
  below. When new rows push rows out of the live 50, the loaded older pages
  are cleared too (they would no longer join the list), and "older" starts
  again below it.
- **An "older" click can do nothing:** an older page in flight when new
  rows push rows out is dropped on arrival (its `data-before` is no longer
  what the button asks for; `static/shard.js`), so no row is lost below a
  gap and no id is shown twice. Clicking "older" again loads the right page.
- **Why:** a status page with every decision would be a log, not a summary;
  and a page left open for days must not grow without bound.
- **Where:** `gregoreo/application/fragments.py` (`PAGE_ROWS`,
  `_timeline_delta`, `timeline_page`), `gregoreo/infrastructure/static/shard.js`.

### A FIRING duration moves only when a sample arrives

- **You might expect:** "firing 12 min so far" on an open alert to count up
  with the wall clock, and a duration for every state.
- **What happens:** an open alert's row and a check page's open episode
  say `firing … so far` from its opening to the newest sample the series
  log holds, in data time; with no new sample it stands still. A closed
  episode says how long it fired, opening to closing (on its alert page's
  status card, `lasted … data`). A closing with no
  data time (a removal) or a wall-clock end says no duration. PENDING and
  RESOLVING say none, and a check row still has no count of series.
- **Why:** data time is the alert's own clock: a wall-clock "so far" would
  move while no sample arrives, and a replay would say another thing than
  the live page. PENDING and RESOLVING durations wait for the facts of
  those states (explorer part 2); inferred from samples, they would not be
  read from the audit.
- **Where:** `firing_html` in `gregoreo/application/page_parts.py`;
  `open_alerts` in `gregoreo/application/fragments.py`, `_episode` in
  `gregoreo/application/pages.py`, `status` in
  `gregoreo/application/alert_cards.py`.

### After a removal, the owed count is smaller than the decisions waiting

- **You might expect:** the banner's "N notifications owed" to be the sum
  of the decisions each alert page says wait behind the failing delivery.
- **What happens:** when a check is removed, or its version changes, while
  delivery fails, the banner counts one closing notice for that identity,
  however many of its decisions waited (and one even when nothing was
  open). An alert page's `blocked_by` still names the closed episode's
  untold decisions.
- **Why:** the count is `ingest`'s own pending count: a closing supersedes
  every earlier decision of its identity, owed or not, so `ingest` will
  send only the closing. Counting the superseded ones would promise
  notifications that never go out.
- **Where:** `ShardView._owe` in `gregoreo/domain/shard_view.py`; the rule
  it mirrors, where `TimeSeriesStore.__init__` rebuilds `_pending` in
  `gregoreo/application/store.py`.

### A check named `.` or `..` is linked by query, not by path

- **You might expect:** `/checks/..` for a check named `..`.
- **What happens:** its links are `/checks?name=..` and
  `/alerts?check=..&group_key=…&opening_lsn=…`; every other name keeps its
  path form.
- **Why:** a browser resolves a `..` path segment before it asks, and the
  URL standard counts `%2e%2e` as one too, so `/checks/..` would load `/`. Refusing such
  names at config load was the other option; it would refuse a config
  `ingest` already accepts.
- **Where:** `alert_href`, `check_href` in `gregoreo/application/page_parts.py`;
  `gregoreo/infrastructure/query_http.py` (routes).

### A static file asked for by another version is not cached

- **You might expect:** every `/static/` answer cached for a year.
- **What happens:** only when `?v=` is the version of the file served now.
  Without it, or by an older version (a page rendered before an upgrade),
  the answer is today's bytes with `Cache-Control: no-store`.
- **Why:** a browser would otherwise keep today's bytes for a year under the
  old version's URL.
- **Where:** `gregoreo/infrastructure/query_http.py` (`_static`).

### A dead check keeps its history

- **You might expect:** a check removed from the config to disappear from
  the explorer.
- **What happens:** it moves to the `dead` section of the status page and
  `/api/shard`, with every episode, delivery and quarantine it ever had;
  `gregoreo explain` still explains its alerts.
- **Why:** the audit outlives retention (ADR [0031](adr/0031-audit-log.md)),
  and "why did this fire last month" is asked of checks that are gone.
- **Where:** `gregoreo/domain/shard_view.py`, ADR [0045](adr/0045-query-process-and-explain.md).

### A name removed and added again is one check

- **You might expect:** the re-added check to start a fresh history, and
  each version of a check to be a check of its own.
- **What happens:** the explorer lists checks by name. A name is live
  while some identity of it is in the newest config; removed and re-added,
  it is the same check, with a gap between its live `periods`; a new
  version continues its history (and an open alert's episode).
- **Why:** a new version is the same check with a new definition; listing
  each version would list every edit as a dead check.
- **Where:** `gregoreo/domain/shard_view.py`, ADR [0045](adr/0045-query-process-and-explain.md).

### An episode a config opened has no chart

- **You might expect:** every alert's page to chart the series that fired.
- **What happens:** an alert announced FIRING by a config (a new check
  meeting a series already over its threshold) names no sample: its
  `inputs` are empty, and its page has facts and no chart.
- **Why:** the chart shows the series the facts name, never one guessed
  from labels. No fact names a series here.
- **Where:** `gregoreo/application/chart.py` (`episode_chart`), ADR [0045](adr/0045-query-process-and-explain.md).

### `query` folds the whole audit at start

- **You might expect:** `query` to answer at once, like `ingest`'s local
  start.
- **What happens:** it reads `audit.log` from its header, in chunks of
  1000 whole writes per tick, and answers meanwhile: each answer is true as
  of its `lsn`, and `reader.caught_up` is false until the fold reaches the
  file's end. The audit is never deleted, so this grows with the shard's
  life.
- **Why:** the view is a fold of the audit and nothing records a
  checkpoint of it yet; bounding it is a later project.
- **Where:** `gregoreo/application/live_shard.py` (`WRITES_PER_POLL`),
  ADR [0045](adr/0045-query-process-and-explain.md).

### A check's definition is shown only when a config defines that very version

- **You might expect:** the explorer to show what each check was, from the
  audit.
- **What happens:** the audit records a check's identity (`name@version`),
  not its definition. A definition is shown when `--config` defines exactly
  that identity (its definition hashes to the version); otherwise
  "definition not recorded": a dead check, an old version, a config that
  drifted, or no `--config` at all.
- **Why:** a definition from a config that does not hash to the identity
  would explain a decision with rules that did not make it. A fact that
  records definitions is planned.
- **Where:** `gregoreo/application/evidence.py` (`definitions`), ADR [0045](adr/0045-query-process-and-explain.md).

### A drop's closing is stamped in wall time

- **You might expect:** every decision of an episode in data time.
- **What happens:** an alert closed by a series drop carries the drop's
  own time, wall time (`"clock": "wall"`), since no sample decided it. On
  an episode's time strip it is *placed*, not plotted at that time.
- **Why:** a TTL drop is decided by the wall clock at a roll, a temporary
  exception to "the wall clock decides only which facts are written" (ADR
  [0032](adr/0032-serve-and-query-are-separate-processes.md), amendment of
  2026-12-13); an operator's drop is wall time by nature.
- **Where:** `transition_clock` in `gregoreo/application/facts.py`, ADR [0045](adr/0045-query-process-and-explain.md).

### A read error never stops the reader; damage seen twice does

- **You might expect:** an I/O error reading the WAL or the audit to show
  as `series_problem` or `audit_problem`, or a chart to say nothing is
  wrong.
- **What happens:** an `OSError` (EIO, EMFILE, EACCES) is never believed:
  it is a doubt, read again on every poll for as long as it lasts. The
  header says "retrying" and a banner names the error; the audit is folded
  anyway. A chart whose series the cache has not read yet says `the series
  log could not be read on the last poll (<the error>); it is read again
  on the next one`; a held series answers its points with the note `…; the
  chart may end short`. The next clean poll clears it all. Damage (a
  record that does not decode) is believed when the next poll meets the
  same verdict at the same place: then `problem`, sticky, and every chart
  says `the log refused the read: <the error>`. Another log, rewritten
  bytes or a shorter file is believed at once.
- **Why:** "no series" would be false: the series exists, the log could
  not be read. An environmental fault (too many open files under a burst
  of streams, a remount) lasts as long as it lasts; believing it on a
  second look stopped the reader for good, until a restart. The cost: a
  file made unreadable for good reads "retrying" for ever, never stopped.
- **Where:** `judge` and `TRANSITIONS` in
  `gregoreo/infrastructure/second_look.py`; `SeriesCache.read` in
  `gregoreo/application/series_cache.py`, `LogInDoubt` and `series_window`
  in `gregoreo/application/chart.py`.

### Every refused request line gets a status line, HTTP/0.9's shape included

- **You might expect:** a refusal of a request line shaped like HTTP/0.9
  (two words, `BAD /`) to get HTTP/0.9's bare body, as the standard
  library's `http.server` answers it, and the same answer on every
  CPython 3.14.
- **What happens:** `http.server` answers in whatever version
  `parse_request` leaves in `request_version` when it refuses, and that
  changed between patch versions: CPython 3.14.5 left HTTP/0.9 for
  `BAD /` (a bare body, no status line), 3.14.11 clears it first (a status
  line). The same server sent different bytes on the host and in the
  gates container. Guessing from the line's words did not hold either:
  `str.split()` also splits on NBSP (U+00A0, the byte 0xA0 as the line is
  read in latin-1) and SP alone does not split on TAB, so `X \xa0 HTTP/1.1`
  and `GET /\tHTTP/2.0` each counted two words one way and lost the status
  line a client that sent a version needs. So `query`'s refusals
  (`send_error`) always answer in HTTP/1.0: a status line, headers, then
  JSON `{"error"}`. Only a real HTTP/0.9 request, a GET, keeps its bare
  body, answered by its route.
- **Why:** the answer is gregoreo's, the same bytes on every Python; a
  request line's only separator is SP (RFC 9112, section 3), and no
  count of its words decides a refusal's shape. The cost: a refused
  HTTP/0.9 client reads a status line before its JSON.
- **Where:** `send_error` in `gregoreo/infrastructure/query_http.py`; found
  by the socket fuzz test in `tests/test_fuzz_decoders.py`, a review probe
  with a TAB and an NBSP before the version, and the Linux-container gates
  on CPython 3.14.11.

## Testing gregoreo

Surprises met while testing gregoreo itself. They matter to anyone writing a
test here, and to the Rust port, which is tested against this version.

### On macOS nothing runs, not even the tests

- **You might expect:** `uv run pytest` or `uv run python -m gregoreo ingest`
  on a Mac runs as it did before ADR 0052, perhaps with a few failures.
- **What happens:** `pytest` stops before collecting anything, exit code 2,
  with one line naming the `gates` service for the whole gate and the `dev`
  service for one test or a slow suite; every
  `python -m gregoreo` command exits 2 before it opens anything, with one
  line naming the `dev` service. The same on any system but Linux.
- **Why:** the log's durability rests on Linux's `fdatasync`, and no other
  platform's sync is kept. Without the refusal a Mac printed hundreds of
  `AttributeError: module 'os' has no attribute 'fdatasync'` among
  thousands of passing tests, which reads as a broken branch, and `ingest`
  left a 0-byte catalog behind before it failed.
- **What to do:** run in the container (docs/development.md, "What runs
  where"). `-m js`, `-m containers` and `-m lazyfs` need more than the image
  has, and run in CI.
- **Where:** `main` in `gregoreo/__main__.py`, `tests/conftest.py`, ADR
  [0052](adr/0052-linux-only.md).

### The container rebuilds its image on every run

- **You might expect:** `docker compose run` uses the image it built the
  first time, as it does by default: it builds only an image that is
  missing.
- **What happens:** the `gates` and `dev` services set `pull_policy: build`,
  so each run builds first; when nothing changed that is a second of cached
  layers. An image started any other way (`docker run linux-gates-gates`,
  an IDE's run configuration) is whatever was built last, which may be an
  older CPython.
- **Why:** without the rebuild, a bump of the base image or of uv was gated
  on the image built before the bump, and passed on the old CPython.
- **Where:** `compose.yaml`, `Dockerfile`.

### The container's copy step can print tar errors and still go on

- **What happens:** each run copies the read-only worktree into the
  container with `tar | tar`. Through a VM's bind mount (Podman or Docker
  Desktop on a Mac) tar may print `file changed as we read it` and exit 1 on
  every run, while the copy is whole. The run prints `tar exited N; the
  listings decide` and goes on.
- **Why tar's status is not trusted:** GNU tar exits 1 for "file changed"
  and also for "file removed before we read it", which an unreadable file
  gets through the same mount while the copy lacks it. So the entrypoint
  compares a listing of the worktree (minus the excludes) with one of the
  copy, names and types, and stops before the command on any difference,
  printing it. A mode-000 file in the worktree stops the run.
- **Limit:** contents are not compared; a file edited during the copy may be
  copied half old, half new.
- **Where:** the entrypoint in `compose.yaml`.

### A seam can hide a call that skips the poison check

- **What happened:** the poison tests failed `FileOps.fsync`, the seam, and
  checked `append`, `read` and `recover` afterwards. `cut_tail`, also a
  truncate and a sync, never checked the poison, and no test called it on a
  poisoned handle. A test that fails `os.fdatasync` itself with EIO, and
  then tries every call, found it.
- **Rule:** a refusal test tries every public call of the refused object,
  not the ones the code was written to refuse.
- **Where:** `WriteAheadLog.cut_tail` in `gregoreo/infrastructure/wal.py`,
  `tests/test_wal.py`, ADR [0039](adr/0039-the-disk-medium.md) ("fsyncgate").

### In a container, an orphan needs an init to be reaped

- **What happened:** `test_a_worker_dies_with_its_parent` (`-m process`)
  timed out in the `dev` service: the compaction worker had exited, but as
  a zombie, still answering `kill(pid, 0)`. Its parent was killed, so it
  was reparented to PID 1, which was the test command itself (the
  entrypoint `exec`s it), and nothing reaped it.
- **Rule:** a container that runs tests which kill parents needs an init as
  PID 1; the services set `init: true`. On a host, PID 1 is an init already.
- **Where:** `compose.yaml`, `tests/test_compactor.py`.

### A sleep is a lower bound, never a margin

- **What happened:** a kill meant to land before `ingest` bound slept up to
  20 ms after start, on the reasoning that a start takes longer. A loaded
  macOS CI runner (before ADR 0052) overslept it past the bind, and the test
  failed.
- **Rule:** a test must not depend on the scheduler being fast. Make the
  condition hold by construction (here: kill at once, with no sleep) instead
  of guessing a margin. Narrowing a margin only makes the flake rarer.
- **Where:** `tests/test_kill9.py`.

### A follower registered is not a follower waiting

- **What happens:** `LiveShard.follow` counts itself in `followers` before it
  first checks for changes and parks in its wait. A test that writes as soon
  as `followers == 1` can land its first writes in that check: they are sent
  at once as a catch-up, not coalesced, and a "one event" test flakes.
- **What to do:** wait until the follower is parked: `Parked`, a condition
  that says so from inside `wait_for`, under the lock the wait releases.
- **Where:** `tests/test_live_stream.py`
  (`test_fifty_writes_within_the_window_arrive_as_one_event`).

### The `-m js` suite needs node

- **What happens:** `uv run pytest -m js --no-cov` runs the page's script
  (`static/shard.js`) in node (`tests/js/shard_harness.js`): the stale
  older page rule against the Python one, and the listeners a request
  leaves. Without `node` on the PATH every test there is skipped, not
  failed; the default run deselects the marker, like `containers`.
- **What to do:** install node before the pre-PR gate; a skipped `-m js`
  run is not a green one.
- **Where:** `tests/test_shard_js.py`, `pyproject.toml` (markers).

### A `ShardView` can hold NaN: compare two folds by repr or as JSON

- **What happens:** a quarantine's cause keeps the failing sample's value,
  and a staleness marker is NaN. NaN != NaN, so two folds of the same audit
  compare unequal with `==`.
- **What to do:** compare what a fold holds by `repr`, or compare the
  answers, which write NaN as the string `"NaN"`. The equivalence machine does
  (`_same` in `tests/test_shard_view_machine.py`).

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

### A mutant is killed only by a test that passes without it

- **What happened:** a mutation run reported every mutant killed. One fuzz
  test killed most of them, unrelated ones too. The mutated copy of the
  tree had brought along `.hypothesis/`, whose saved failing example
  (`text='b'`, a hostile label landing in the same group as the store's
  own `host="b"` series) failed that test with no mutant at all.
- **Rule:** run the unmutated copy green first. Copy no `.hypothesis/`. A
  kill counts only when the run's FAILED lines name a test (its log lines
  are not one). And a fuzzed text that is also a name or a group in the
  fixture changes the fixture's shape, not only its text: exclude such
  collisions by name, and say why.
- **Where:** `COLLIDING` in `tests/test_fragments.py`.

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

### A row's own grid cannot size a column to its widest cell

- **What happens:** each row of a list is its own grid, so a `max-content`
  track is as wide as that row's cell, and the next column starts at a
  different x in every row. The open alerts, the series and the episodes
  lists are therefore grids themselves, and their rows take the list's columns
  (`grid-template-columns: subgrid`): a column is as wide as its widest
  cell across the rows, and the series' strips start at one x.
- **The catch:** a run's episodes sit inside its `<details>`, not in the
  list's grid, so a subgrid there would have no grid to take columns
  from; those rows size their own columns.
- **Why not a wider em:** the texts in one column vary from "45s data"
  to "400d 0h data", and a time's zone suffix from "UTC" to "UTC+14:00".
  The fixed 8em and 10em tracks ran over ("10m 30s data", "firing 6m 30s
  data so far not sent ✗"); 9em, 16em and 18em held every text the test
  board writes but left a column wider than its widest cell, room taken
  from the name and the strip. `max-content` needs no guess either way.
- **Where:** `gregoreo/infrastructure/static/shard.css` (the wide screen's
  rows), checked by `tests/test_page_boxes.py` in a browser.

### A column squeezed to a few pixels overflows nothing and overlaps nothing

- **What happens:** a `minmax(0, 1fr)` track gets what the other tracks
  leave. On the status page at 1440 px, the open alerts' since column took
  its one-line width (221 px) in a 668 px card and left the name 9 px:
  with `overflow-wrap: anywhere` every name broke one character a line.
  Wrapped text stays inside its box, so the overflow and overlap checks
  passed.
- **The fix:** the name has a floor (10em), and the since cell wraps
  where the row has no room for its one line.
- **Testing lesson:** a layout check needs a readability bound as well as
  overflow and overlap: no cell whose text takes two or more lines is
  narrower than 8ch, and the open alerts' name keeps 10em where columns
  are.
- **Where:** `gregoreo/infrastructure/static/shard.css` (`.rows.alerts`),
  `tests/test_page_boxes.py`.

### The point nearest the pointer is nearest on the screen, not by x

- **What happens:** the chart's line is decimated to the plot's pixel
  columns, and a column keeps up to four points (its first, last, lowest
  and highest). Picked by x alone, a pointer on any of them showed the
  column's earliest; `static/chart.js` picks the nearest by screen
  distance, x scaled to the box's width and y in px.
- **Why it is surprising:** with one point per column, x alone is right,
  and a test aiming at a vertex's x only passes.
- **Where:** `readout` in `gregoreo/infrastructure/static/chart.js`;
  `tests/test_chart_js.py` aims at a vertex's x and y.

### The point's label crossed a decision's word on a wide screen too

- **What happens:** a decision's sample is where a reader points most,
  and its word (`closed`, `fired`) is drawn right beside its dot, so a
  label placed by a fixed rule (right and above) lay on that word even
  at 1440 px, and on a phone over the y ticks and `> 0.9` as well. A halo
  per glyph did not help: two texts crossing read as one smear.
- **The fix:** the label lies on a backing in the panel's colour, inside
  the plot, at the place beside the dot that covers the fewest other
  texts and points of the line; only where every place covers a text are
  those hidden while the label shows.
- **Where:** `place` and `show` in `gregoreo/infrastructure/static/chart.js`;
  `tests/test_page_boxes.py` checks that no other shown text crosses the
  backing.

### The browser layout test runs one harness for its whole module

- **What happens:** `tests/test_page_boxes.py` lays out every page at
  every width in every view in one node harness, about 12 s alone. Beside
  a parallel test run it took over 120 s, the old limit, and the timeout
  errored all of the module's tests at once; killing node alone also left
  its headless Chrome running.
- **The fix:** the harness may take 600 s, a bound on a hang rather than
  a budget, and runs in a process group of its own, stopped whole on a
  timeout.
- **Testing lesson:** a fixture that serves many tests from one slow run
  turns one load spike into every test's error; bound it generously and
  leave no browser behind.
- **Where:** `laid_out_by_harness` in `tests/test_page_boxes.py`.

### A label on a hidden chart froze the tab

- **What happens:** a page draws its chart twice, for a wide screen and a
  phone, and shows one. A label said again on the hidden one (a zone
  switch says a shown label again) is measured in a box of width 0, so
  its room can be under 0; `wrapped()` then cut an empty word into empty
  pieces forever, and the tab froze.
- **The fix:** a word is cut only while it has characters, each piece at
  least one character (never half of a UTF-16 pair: an emoji cut between
  its two units drew as two replacement glyphs).
- **Where:** `wrapped` in `gregoreo/infrastructure/static/chart.js`;
  fuzzed by `tests/test_wrapped_fuzz.py` with rooms of 0, under 0 and NaN.

### Thinning the line dropped the decision's own sample

- **What happens:** the chart keeps four points per pixel column (first,
  lowest, highest, last). A decision's sample between a higher and a lower
  one in its column was dropped, though its marker, drawn from the fact,
  stayed: pointing at `fired` showed the sample beside it, with no decision.
  At a 15 s scrape that is an episode of about 8 hours on a phone; the
  board's episodes hold under 20 samples, so no page under test thinned.
- **The fix:** `decimate` keeps every decision's sample besides the four.
- **Where:** `decimate` in `gregoreo/application/svg.py`;
  `tests/test_chart_fidelity.py`.

### Two facts at one LSN gave a page two equal ids

- **What happens:** a fact row's id was `f-<lsn>`. A config change writes
  two facts in one record, the new version's `config_applied` and the old
  one's `check_removed`, so a check page held two `id="f-<lsn>"`: invalid
  HTML, and a link to that id reached the first only. The alert page's
  strip, drawn twice (wide and phone), also wrote every hatch's pattern
  id twice.
- **The fix:** a fact row's id is `f-<lsn>-<index>`, its place in its
  record (`page_parts.fact_id`); a link to the fact at an LSN targets
  index 0, and the live timeline's trim deletes by the full id. The
  alert page writes its hatches once, in an SVG of their own.
- **Where:** `gregoreo/application/page_parts.py`, `alert_page.py` (`_strips`);
  `tests/test_fact_ids.py` checks every id on every page is unique.

### A quarantine's fact is not always its audit write's first

- **What happens:** a check that raises is quarantined in a WAL record of
  its own, but the quarantine reaches the audit in the same write as the
  batch that raised it, after that batch's transitions. Its fact id is
  then `f-<quarantine lsn>-1` (or more), and a banner linking to `-0`
  named an id the check page does not hold.
- **The fix:** the board model reads each problem's fact's place from the
  view (`board._fact_place`: a quarantine among its check's facts, a
  failing delivery on the timeline), and the banner links to it.
- **Where:** `gregoreo/application/board.py`, `fragments.problems_section`;
  `tests/test_fact_ids.py`.

### A failing delivery's banner can link off the status page

- **What happens:** the status page lists the shard timeline's newest
  `PAGE_ROWS` facts. While the notifier is down, an operator retiring
  more hosts than that writes as many newer timeline facts (drops), and
  the failing delivery's row leaves the page; its banner's `#f-…` then
  named nothing there.
- **The fix:** the banner links to its row while the row is on the page,
  and to `/timeline?before=<its LSN + 1>#f-…` (the timeline's own page,
  which holds it however long the timeline grows) once it is not
  (`page_parts.timeline_place`, through `board._fact_place`). An alert's
  who knows card links to the same fact by the permalink alone
  (`/timeline?before=…#f-…`): its page is rendered once, nothing moves
  its link afterwards, and the status page's rule read at render time
  dangled once newer facts arrived. On a live page, new timeline rows during an
  open problem re-render the banners, so the link moves when the trim
  cuts the row (`fragments.delta_fragments`).
- **Where:** `gregoreo/application/board.py`, `timeline_html.timeline_from`,
  `infrastructure/query_http.py`; `tests/test_fact_ids.py`.

### The layout harness refuses a page without `main`

- **What happens:** under load, a browser layout run once measured a page
  before it was there: the harness waited for any `load` event, and the
  new tab's own `about:blank` could fire one after `Page.enable`. The
  test then got `"main": null` and failed on unpacking it, with no word
  of what had been loaded.
- **The fix:** the harness waits for the `load` of its own navigation
  (by its loader id), then for a complete document in the page, with no
  timer. Every page gregoreo serves has a `main`, so a page without one
  (an error page, an API answer) stops the run and names its URL.
- **Where:** `tests/js/layout_harness.js`; `tests/test_check_page_layout.py`.

### A lifecycle edge takes an index but is no fact row

- **What happens:** a sample's audit write holds a lifecycle edge
  (`PhaseEntry`) before the decisions it caused, and the edge takes an
  index in that write, but no row is built for it. A fact's `position.index`
  may therefore be above 0 with no visible fact before it, and a write of
  edges alone is an empty live delta.
- **Why:** edges come at sample rate; as rows they would bury a check's own
  facts. The series-phase fold shows them as lanes, on the read side, later.
- **Where:** `NOT_FACT_ROWS` in `gregoreo/application/facts.py`;
  `delta_text` in `gregoreo/application/live_shard.py`.

### LazyFS reads a config path containing "-o" as a missing one

- **You might expect:** a work directory name is only a name, so any
  `tempfile.mkdtemp` directory can hold the LazyFS config.
- **What happens:** LazyFS (pinned commit 3edad01) applies
  `strcasestr(arg, "-o")` to the argument after `--config-path`, takes a
  match for a FUSE option, and falls back to the relative
  `config/default.toml`, then aborts with -6. The match ignores case
  (`-O`) and can be anywhere in the path, for example in a `TMPDIR`. A
  suffix starting with "o" in `lazyfs-<suffix>` (1 in 37 per directory)
  trips it: about 10% of runs of the `lazyfs` job, calculated as
  1 - (36/37)^4 over the 4 directories of a job, not measured. A different
  test fails each time.
- **The fix:** the driver starts LazyFS with the work directory as its
  working directory and passes the bare `lazyfs.toml`, so the argument
  never depends on a directory name. A test names a work directory
  `lazyfs-o0000000` and checks that the working directory plus the argument
  resolve to the config written.
- **Where:** `tests/lazyfs/driver.py`; `tests/test_lazyfs_driver.py`.
