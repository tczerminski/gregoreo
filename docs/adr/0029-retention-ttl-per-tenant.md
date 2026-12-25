# 29. Retention: a TTL per tenant, segments deleted at the roll

- Status: Accepted; refined by [0031](0031-audit-log.md) (the disk limit
  leaves out the audit log, which retention never deletes) and
  [0040](0040-compacted-segments.md) (checks warm up from the hot tail);
  amended 2026-12-12 by [0042](0042-local-recovery.md) (every deletion is
  a fact; live equals restart covers resends at the hot tail's boundary;
  a start never rolls); amended 2026-12-23 by [0074](0074-shard-not-tenant.md)
  (the words: a TTL per shard, `shard.json`); amended 2026-12-25 by
  [0072](0072-ingest-has-one-thread.md) (`durable_lsn` is gone);
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): no delivery round
- Date: 2026-12-10
- Refines: [0019](0019-retention-wal-truth-within-retention-history-to-plugins.md)
  (the window it speaks of, made concrete; plugins are still to come)

## Context

Segments (ADR 0025) and a snapshot at the start of each (ADR 0027) make it
possible to delete old log without losing what it decided: the catalog
keeps every series, the newest snapshot keeps check states, owed and
delivered notifications, open alerts and each series' newest time. What
was missing is the policy: what goes, when, and what keeps data time from
fooling it. The rules it must keep: retention changes no decision of a
check that runs throughout (see "Consequences"), and nothing is deleted
before its TTL without a record of it in the log.

## Decision

- **One TTL per tenant** (`Retention.ttl_ms`, config `"retention": "15d"`,
  default 15 days as in Prometheus). Two TTLs means two tenants: one log,
  one policy. Per-check or per-series TTLs would need a segment to be
  split by who owns its samples.
- **Deleted at the roll, oldest first.** After every successful roll (the
  new segment's snapshot is durable), each closed segment whose newest
  sample is older than `wall clock - TTL` is deleted, oldest first,
  stopping at the first one that isn't (deleting a later one would leave
  a gap, which recovery reads as lost data). **Never the newest closed
  segment**: a check that starts (a new config, a subscribe) warms up
  from the retained log, and keeps at least a segment's worth of recent
  history that way, however short the TTL. A segment without samples
  (deliveries, configs only) holds no data the TTL protects and goes with
  its neighbours. Each segment's newest sample time is tracked as samples
  are written and read back on recovery (`SegmentInfo.newest_timestamp`).
- **Owed notifications don't block a deletion.** They are in the
  snapshot (ADR 0027), so a notifier that is down for a week needs no old
  segment; this is the reason they are in the snapshot.
- **Wall clock against data time.** Retention compares a segment's newest
  sample (data time) with the wall clock. Checks keep deciding in data
  time only (ADR 0005): retention is an operational policy, not a
  decision, and it changes none.
- **Ingestion bounds.** A sample older than `wall clock - TTL` is refused
  (`TooOld`): it would be deleted at the next roll. A sample more than
  `future_margin_ms` (default 10 min; `"future_margin"` in tenant.json, a
  positive duration) ahead of the wall clock is refused
  (`TooFarInFuture`): one sample stamped 2030 would make its segment, and
  every older one, look recent for years, and its series would refuse
  every honest sample until then. Both are `ValueError`, reported per
  sample like any rejection. Only with retention configured.
- **RAM.** After the pass, samples older than `wall clock - TTL` leave the
  registry. Definitions stay, and each series' newest time, so a late
  sample is still refused and a series keeps its ID.
- **Disk limit, off by default** (`max_disk_bytes`, option B).
  Over it, the oldest closed segment is deleted even within its TTL (the
  newest closed one too, the active one never, so it is a target, not a
  quota), like Prometheus' `retention.size` taking precedence over
  `retention.time`. Each such deletion is a `RetentionForced(start, end,
  reason, at)` domain event (record type 11), written *before* the
  delete; a recovery that finds one naming segments still there deletes
  them, so the record is always true of the log. Off by default means the
  default never loses data within the TTL; a disk that fills is for a
  system alert (to come) to report.
- **Over a memory medium first** (ADR 0023). The disk medium is the next
  project: `DiskMedium(directory)`, directory syncs on create and delete,
  then `open_store` over `TenantLog`. (Done, with `open_store` removed
  instead: `open_tenant_store` over a `DiskMedium`, ADR 0039.)

## Options

- **When to run.** A timer (a thread, and a pass that may land in the
  middle of a batch) or at the roll (chosen): the only moment a segment
  becomes deletable, after the snapshot that makes it unneeded.
- **What "old" means.** Data time alone (the newest sample seen as "now":
  one skewed client deletes a tenant's history), wall clock alone
  (chosen), with ingestion bounds keeping data time near it.
- **The forced deletion's record.** After the delete (a crash in between
  deletes data with no trace of why) or before it, completed on recovery
  (chosen: the WAL's own discipline, intent first).
- **Rolling a segment by age as well as by size.** Rejected: it brings
  nothing without a "deleted within N days" guarantee to go with it, and
  can be added later. Segments roll by size only, hence "Eviction happens
  only at a roll" below.
- **Tracking a segment's newest sample.** In its header (known only once
  the segment is closed, and a header can't be rewritten without breaking
  the hash chain), rereading the segment when retention asks (a decode of
  the whole segment per roll), or an int per segment kept in memory
  (chosen).

## Consequences

- **Retention never changes a decision** of a check that runs throughout:
  tested over 50 seeded workloads (the same notifications, LSNs included,
  and the same state after a restart, as a store without retention), and
  by the snapshot-equivalence state machine run with retention
  (`RetentionEquivalence`, tests/test_retention.py).
- **A check that starts warms up from what is retained.** A new identity,
  or one without a snapshot section, sees only retained samples; its
  state matches a store that kept everything only if it depends on no
  sample older than that. Counting checks depend on their last few
  samples, so a TTL that holds them is enough; a run of NaN (ignored by
  checks) can stretch that memory past any TTL. An alert is never left
  open by it: definitions are never deleted (the catalog), so every group
  keeps its series, and an announcement or a closing still reaches it.
- **Eviction happens only at a roll**, of segments and of samples in RAM
  (and once at a restart, for RAM), so a slow tenant with 64 MiB segments
  can hold data well past its TTL until its active segment fills.
- **The disk limit counts the catalog, which retention never shrinks.**
  `TenantLog.size()` is every file of the tenant, the catalog included,
  and the catalog only grows, with every series ever defined (ADR 0025).
  Under heavy series churn, once the catalog and the active segment alone
  exceed `max_disk_bytes`, every roll force-deletes every closed segment:
  the tenant keeps only its active segment, and each roll writes one
  `RetentionForced` per segment it deletes. Counting segments only was
  the other option: the limit would then not be what the disk holds, and
  a tenant could fill its disk while under its "limit" with no trace in
  the log. Counting everything keeps the limit honest, and the
  `RetentionForced` records make the cause visible; the system alert for a
  disk over its limit (to come) is what should report it. Likewise for
  state, not disk: checks keep the states, and the registry the newest
  time, of series that will never be written again, in RAM and in every
  snapshot. That part is now ADR 0030's: a roll drops every series past
  the TTL, from the checks and the registry. And the catalog now shrinks
  (ADR 0030, "The catalog shrinks: generations"): a dropped series leaves
  it once its drop's segment is gone, so churn whose series the TTL drops
  levels off below a limit set above it. The case above remains for
  series that are never dropped (a growing set of live series), which
  the catalog must keep.
- **Forced records age too.** A `RetentionForced` lives in a segment that
  a later forced deletion may delete; projections see every one as it is
  written. The audit log keeps every one past retention (ADR 0031).
- **Deletes are failure points.** `MemoryMedium.fail_after(..., deletes=True)`
  (and `for_each_failure(..., deletes=True)`) counts a delete as a write:
  clean, the file stays; "torn", it is gone and the process dies right
  after.
- **Not there yet:** retention blocked by archive plugins and the
  downsampler (ADR 0019; dashboard downsampling stays inside gregoreo,
  later), the system alert for a disk over its limit, and the disk medium.

## Amendment (2026-12-12): the live store answers what a restart would

The WAL is the only source of truth, so whatever the live store answers is
what a store restarted at that moment would answer. A restart rebuilds the
samples in memory by replaying the retained segments, then evicts by the
clock (`evict_before(clock - ttl)`); a snapshot carries newest times, for
the out-of-order guard, but no sample (ADR 0027). Three cases differed,
found by the compaction time-lapse:

- **An idle tenant** doesn't roll, so eviction didn't run and `latest`
  answered with samples past the TTL. Now `latest` skips a sample older
  than `clock - ttl` at read time, by the predicate eviction uses (a sample
  at the cutoff is kept by both). Options were a periodic tick (the store
  has no thread; an idle delivery tick is a later project of its own) or
  the read-time bound (this): eviction stays a way to free memory.
- **A disk limit** deletes a segment within the TTL, and its samples stayed
  in memory until they passed the TTL: `latest` answered with them, and a
  resend of one was a duplicate live and out of order after a restart. Now
  the log's delete, which already read the deleted segment (either form)
  for its catalog check, returns each series' newest sample time in it,
  and the store trims, per series, the samples up to that time: a prefix
  of the series' samples, since deletion goes oldest first and a series'
  samples grow in LSN and time together. For a TTL deletion the trim
  changes nothing (every sample in it is past the cutoff, which eviction
  applies). The cost is no extra read: the deleted segment is read once,
  as before, and no other segment is read (a first version read it through
  the log's cross-segment reader, which expanded the next segment's `.col`
  too and failed the delete on damage there). That read is not free in
  time: a `.col` was expanded, every block decoded, 1.66 s for an 8 MiB
  segment on the writer thread; it is now skimmed, its index and
  non-sample streams read and no block decoded, 0.12 s (ADR 0040,
  "Retention deletes a `.col` without decoding a block"). A damaged
  deleted segment (as its read finds it: for a `.col`, by its physical
  hash, layout and index order) stops the store before anything is
  deleted, with its RetentionForced already written; a restart refuses
  the same segment. Options were the
  LSN of each series' newest sample (one int per series: exact for
  `latest`, not for the duplicate check), the LSN of each sample (eight
  bytes per sample, to save the read), or this.
- **`durable_lsn`** (`/status`): a restart counts the newest segment's
  snapshot record as durable, and the live roll that wrote it did not, so
  after a roll with no write since, the two differed. Now the roll advances
  `durable_lsn` to the snapshot's LSN (it is synced) and tells the writer at
  once (`on_durable`), whose next view would otherwise be the first to show it.
  Amended 2026-12-25: `durable_lsn` is gone, with `ingest`'s `/status` (ADR
  [0072](0072-ingest-has-one-thread.md)), and so is this advance.

What stays: segment files are still deleted only at a roll, so an idle
tenant's old segments stay on disk until its next write (docs/gotchas.md).

## Refinement (2026-12-12): checks warm up from the hot tail, not from all that is retained

ADR [0040](0040-compacted-segments.md), "The hot tail". The consequence
above, "a check that starts warms up from what is retained", is narrowed:
a check warming up (a new identity, a subscribe, a check without a
snapshot section at recovery) replays samples from the start of the newest
closed segment on, whatever form the older segments are in. Definitions,
drops, HA changes and quarantine facts still come from the whole log.
"Never the newest closed segment" above is what keeps that warm-up window
at least a segment long, so it is unchanged. Retention deletes a `.col`
exactly as it deletes a `.seg`, by its newest sample time (from its
index), and a deletion cancels a compaction open on that segment.

## Amendment (2026-12-12): local recovery

ADR [0042](0042-local-recovery.md). Three things change in this ADR.

**Every deletion is a fact.** A TTL deletion now writes a
`RetentionForced(reason="ttl")` before its file goes, as the disk limit's
`"max_disk_bytes"` always did: the manifest each snapshot carries must be
derivable from a snapshot plus the facts after it. One fact names exactly
one segment, the oldest, and the store writes, dispatches and audits it
before the delete (`TimeSeriesStore._forget`). So "Forced records age too"
now holds for every deletion, and the audit has one `RetentionForced` per
deleted segment, TTL or not.

**The live store answers what a restart would, at the hot tail's boundary
too.** A restart now replays only the hot tail (the newest closed segment
and the active one) and holds each series' newest sample from the
snapshot, so the live registry holds the same: at every roll it drops each
series' samples older than the new hot tail's start, keeping the newest
(eviction by position). The "disk limit" case above changes with it: the
log's delete no longer returns each series' newest time, and the store no
longer trims by time. The `RetentionForced`'s dispatch trims every held
sample written below the deleted segment's end, by LSN, live and on
replay alike, and a segment's delete reads it only for the catalog check
(a segment this process never read, not even that). What follows for
resends: a resend older than the hot tail's start, other than its
series' newest, is refused as late (`OutOfOrderSample`, a 400 on remote
write), where it was a duplicate (204). Live and a restart refuse it alike.
The equivalence machine compares a drawn resend's decision, the hot
tail's boundary included, at every step.

**A start never rolls.** A start ends with a delivery round and no roll.
Live, a roll's retention and a compaction's commit write facts into the
segment that roll just began and may fill it; live rolls it at the next
batch. A start that rolled at once would differ from live until that
batch: durable LSN, manifest, hot tail (so resend decisions) and a
deletion the disk limit forced. Options were looping rolls until the
active segment is under its size (a new live cadence, and a loop that
must be shown to end), one live roll right after such facts (a second
retention trigger, which ends only if its own facts don't fill the
segment again), documenting the window (where a recovery bug would hide)
or no roll at start (chosen). What it gives up: an idle tenant's TTL pass
waits for its next batch after a restart, as it does live; reads are
bounded by the clock either way. A start still evicts samples past the
TTL from memory (`evict_before`), "once at a restart, for RAM" above; it
deletes only what durable facts already name, and starts no retention
pass until the next batch's roll.

In "checks warm up from the hot tail" above, "definitions, drops, HA
changes and quarantine facts still come from the whole log" now reads:
definitions and drops from the catalog below the hot tail and the events
in it; HA leaders from the hot tail's snapshot, then its changes;
quarantine facts from the snapshot's `problems` and the hot tail.

## Amendment (2026-12-23): the words

ADR [0074](0074-shard-not-tenant.md). The text above stays as it was written.
Where it says "tenant", read "shard": one TTL per shard, and two TTLs mean two
shards. `tenant.json` is `shard.json`, and `open_tenant_store` is `open_store`,
not the removed function of that name mentioned above. The decision is the
same.

## Amended 2026-12-25: no delivery round

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)). A start ends
without a round, and still never rolls. The roll and the retention pass are
`TimeSeriesStore.roll_and_retain`.
