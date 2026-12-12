# Glossary

gregoreo's own terms, in plain words, each with where it is decided or
lives. Names in `code` are the names the code uses, so you can grep for
them. The ADRs carry the reasoning; this page only says what a word means
here, and what it doesn't.

New terms are added in the same change that introduces them, as for
[docs/gotchas.md](gotchas.md). A reviewer who meets a term of ours missing
here treats it as a finding.

---

**Abort (`compaction_abort`).** Cancelling a compaction job: its partial
`.col` is deleted and the `.seg` stays as it was. Refused (`ValueError`)
once the job's `SegmentCompacted` is durable, because from then on the
`.col` is the segment. → [ADR 0040](adr/0040-compacted-segments.md)

**Active segment.** The newest segment, the only one still written to. When
it is full, it rolls. Never deleted by retention, never compacted. Not the
same as the *hot tail*, which also includes the newest closed segment.
→ [ADR 0025](adr/0025-segments-and-series-catalog.md)

**Alert.** What a check tells the world about: one per check, or one per
group with `independent_by`. It is FIRING while at least one series of its
group fires, OK otherwise. Not a series' state: a series can be PENDING,
an alert never is. → [ADR 0028](adr/0028-a-check-is-one-alert.md)

**Alert transition (`AlertTransition`).** A decision: an alert went OK →
FIRING or back, at the LSN of the record that caused it (a sample, a
config, a drop: its `cause`). Derived from the log, never written to it;
replay makes the same ones again. One kind of *notification*.
→ [ADR 0028](adr/0028-a-check-is-one-alert.md),
[`checks/base.py`](../gregoreo/domain/checks/base.py)

**At-least-once delivery.** Every notification is delivered, possibly more
than once (after a crash, or a failed round), never lost. Receivers
deduplicate on `(check, version, group, lsn)`. Not exactly-once.
→ [ADR 0006](adr/0006-at-least-once-delivery.md)

**Audit log (`audit.log`).** A second file beside the segments, holding
every domain fact except raw data (samples, definitions), each decision
with the sample that caused it. Written after the WAL, never deleted by
retention, so the history outlives the TTL. Derived from the WAL, not a
second source of truth: recovery appends what it lacks.
→ [ADR 0031](adr/0031-audit-log.md)

**Backlog (compaction).** The closed segments, older than the newest closed
one, that are still `.seg`: waiting to be compacted, oldest first. Normal
for a moment after a roll; growing means a build keeps failing (see
*head-of-line blocking*). `TimeSeriesStore.compaction_backlog`.
→ [ADR 0040](adr/0040-compacted-segments.md)

**Build (compaction).** Making a `.col`'s records from a closed `.seg`, and
proving them lossless by expanding them back and comparing byte for byte.
Done by a child process of `serve` (`compacted.build_from_path`), never by
the writer thread; it only reads.
→ [ADR 0040](adr/0040-compacted-segments.md),
[`compacted.py`](../gregoreo/infrastructure/compacted.py)

**Catalog (series catalog).** The files `series.<lsn>.catalog` that hold
every series definition (and drop) the log still needs, so a series
outlives the segment it was defined in. Written in generations; a new one
leaves out series whose drop's segment is gone. Not a cache: recovery
checks it against the segments. → [ADR 0025](adr/0025-segments-and-series-catalog.md),
[ADR 0030](adr/0030-dropping-series.md)

**Check.** A projection that decides: it follows the series its matcher
selects, keeps a state per series (OK, PENDING, FIRING) and emits alert
transitions. It judges each sample in the write path, as soon as the
sample is durable. → [ADR 0001](adr/0001-wal-is-the-source-of-truth.md),
[`checks/base.py`](../gregoreo/domain/checks/base.py)

**Check identity (`name@version`).** What a running check is known by: its
name and a 16-hex-char hash of its definition (`Check.identity`). Change any
parameter and it is a new identity, which starts fresh. Not the name alone:
two versions of `cpu_high` are two identities.
→ [ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)

**Check type.** The rule a check follows: `threshold` (`ThresholdCheck`) or
`n_of_m` (`NOfMCheck`), the `"type"` of a check's JSON file. A type defines
its initial state, how one sample moves it, and a codec for its snapshot
section. → [`config.py`](../gregoreo/config.py)

**`CheckRemoved`.** The notification that closes every alert of an identity
a config no longer lists, at the LSN of that `ConfigApplied`. A receiver
closes whatever it holds open for it. A check added back later is a new
check. → [ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)

**Closed segment.** Any segment but the active one: complete, synced and
never written again. Only closed segments are deleted by retention or
compacted. → [ADR 0025](adr/0025-segments-and-series-catalog.md)

**`.col` (compacted segment).** A closed segment in its columnar form,
`wal/<start:020d>.col`: each series' samples together in blocks, an index,
and every other record kept. It expands back to the segment's records
byte for byte, at the same LSNs. A record file like a `.seg`, but its
offsets are its own, from 0. Not a copy beside the `.seg`: once committed
it replaces it. → [ADR 0040](adr/0040-compacted-segments.md)

**`COL_RECORD_TARGET`.** How large a `.col` record gets (64 KiB): blocks are
packed into records, and streams cut into records, up to it. Every record
is one fsync on the writer thread, so this sets how many fsyncs a
compaction costs. Not the block size (`MAX_BLOCK_SAMPLES`).
→ [ADR 0040](adr/0040-compacted-segments.md), "Packed records"

**Compaction (segment compaction).** Rewriting every closed segment but the
newest as a `.col`, oldest first, one at a time: build in a child, write in
slices, seal, commit with `SegmentCompacted`, retire the `.seg`. Lossless.
Not the catalog's compaction (new catalog generations, ADR 0030), and not
downsampling. → [ADR 0040](adr/0040-compacted-segments.md)

**`ConfigApplied`.** The fact that says which check identities the store
runs from its LSN on (and the config repo's commit). Written when the set
changes. Identities that left get a `CheckRemoved`; new ones announce
where their warm-up ended. → [ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)

**Data time.** Time as the samples' timestamps say, not the wall clock.
Checks measure every duration in data time, so a replay decides exactly as
live did. Retention is the exception: it compares data time with the wall
clock. → [ADR 0005](adr/0005-data-time-in-checks.md)

**Data-oriented design (ECS).** The direction for the Rust rewrite: data
laid out for the CPU, e.g. the series registry and check state as
struct-of-arrays in an entity-component-system style, not a map of objects
per series. Not how the Python version is written: that one is for human
readers. → [ADR 0036](adr/0036-target-language-rust.md), amendment

**Debounce (`for_duration`, `resolve_for`).** How long a `threshold` check's
condition must hold, in data time, before it fires (`for_duration`) or
resolves (`resolve_for`). Meanwhile the series is PENDING (or still FIRING,
while resolving). `n_of_m` debounces by count instead (n of the last m
samples). → [ADR 0005](adr/0005-data-time-in-checks.md),
[`checks/threshold.py`](../gregoreo/domain/checks/threshold.py)

**`Delivered`.** The domain fact a delivery round writes: each notification
sent, to whom, how, where and when, and the LSN up to which everything
went out. A restart resumes delivery after it.
→ [ADR 0017](adr/0017-delivered-is-a-domain-event.md)

**Delivery.** Handing pending notifications to the notifier, in LSN order,
in rounds (after each batch, and at start). A failing notifier stops the
round and never fails ingestion. → [ADR 0006](adr/0006-at-least-once-delivery.md)

**Disk limit (`max_disk_bytes`).** An optional cap on a tenant's bytes on
disk. Over it, the oldest closed segment is deleted even within its TTL,
recorded first as a `RetentionForced`. A target, not a quota: the active
segment is never deleted. Off by default.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Dropped series (`SeriesDropped`, `drop_series`).** A series forgotten for
good: by an operator (`store.drop_series(matcher, note)`) or by retention
once it has had no sample within the TTL. It leaves the registry, every
check and every read at the drop's LSN; alerts it held open close with
cause `series_dropped`. Its samples stay in their segments until those are
deleted. Its ID is never reused. → [ADR 0030](adr/0030-dropping-series.md)

**Durable LSN (`durable_lsn`).** The LSN of the newest synced record the
store has applied, shown at `/status`. Ahead of `as_of_lsn` means the
writer is stuck (a notifier blocking a delivery round).
→ [ADR 0038](adr/0038-problems-are-facts.md),
[`problems.py`](../gregoreo/domain/problems.py)

**Fact (domain fact).** A domain event written to the WAL: something that
happened and stays true, which replay must find, such as `ConfigApplied`,
`RetentionForced`, `SegmentCompacted`, `CheckQuarantined`. Not an alert
transition: those are derived, not written. Every fact but raw data is
also audited. → [ADR 0001](adr/0001-wal-is-the-source-of-truth.md),
[ADR 0038](adr/0038-problems-are-facts.md)

**Fail-stop.** What `serve` does when the log fails at runtime (a failed
write or sync): it stops accepting, answers what waits with 503, and exits
70, so a supervisor restarts it and recovery replays the log. Not retried
in place: a failed fsync can't be trusted (fsyncgate). Not used for a
failed compaction build, which loses nothing.
→ [ADR 0039](adr/0039-the-disk-medium.md)

**Group commit.** Writing a whole batch (a scrape, a remote-write request)
as one WAL record with one sync; a batch over 64 KiB is cut into several
records. Each sample still has its own LSN.
→ [ADR 0013](adr/0013-group-commit-one-record-per-batch.md)

**HA pair.** Two (or more) scrapers sending the same targets, the
*replicas* of one *cluster*. gregoreo keeps the samples of one replica, the
*leader*, and drops the others' (answered 204).
→ [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md)

**Head-of-line blocking (compaction).** Compaction goes oldest first, so a
segment whose build fails every time holds back every newer one until
retention deletes it. Accepted and made visible: each WARNING names the
stuck segment and the backlog. → [ADR 0040](adr/0040-compacted-segments.md)

**Hot tail.** The active segment and the newest closed one, always plain
`.seg`. Checks warm up from it, not from everything retained. Defined by
position (which segments), not by time.
→ [ADR 0040](adr/0040-compacted-segments.md), "The hot tail"

**Label normalization (`normalize_labels`).** The one rule every ingest
path applies to turn labels into a series: an empty value is no label; a
name sent twice, or no `__name__`, is refused.
→ [ADR 0037](adr/0037-labels-normalized-at-ingest.md)

**Labels (`Labels`).** A series' name/value pairs, `__name__` included,
kept canonical (sorted). Ours that stay in the data are `gregoreo_*`;
ones never stored are `__x__` (such as `__replica__`).
→ [ADR 0004](adr/0004-series-definitions-and-ids.md),
[ADR 0035](adr/0035-label-names-gregoreo-prefix-and-dunder.md)

**Leader (HA).** The one replica of a cluster whose samples are kept now.
State, not a label; every change is a `HaLeaderChanged` fact, decided from
sample timestamps (another replica takes over after the leader is silent
for `failover_timeout_ms`). → [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md)

**Live equals restart.** The rule that whatever the running store answers
is what a store restarted at that moment would answer, because the WAL is
the only truth. Tested at every checkpoint of the time-lapse tests.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md), amendment

**LSN.** A record's log sequence number: its byte offset in the log
(`.seg` files are named by their first LSN). Each sample in a group-committed
record has its own LSN, its entry's offset. In a `.col` the LSNs are
stored inside; its own offsets are not LSNs.
→ [ADR 0002](adr/0002-wal-record-format.md)

**`MAX_COL_SPAN`.** The longest segment a `.col` may hold, 2 GiB: a constant
of the format that bounds what a `.col` can make recovery decompress. A
longer segment stays a `.seg`. → [ADR 0040](adr/0040-compacted-segments.md),
"Format bounds"

**Notification (`Notification`).** What the store hands the notifier: an
`AlertTransition` or a `CheckRemoved`. Not the delivery itself, which is
recorded as `Delivered`. → [`checks/base.py`](../gregoreo/domain/checks/base.py)

**One alert per check (`independent_by`).** A check evaluates each series on
its own, but reports one alert: FIRING when its first series fires,
resolved when its last stops. `independent_by: ["cluster"]` makes one
alert per value of the listed labels (a *group*).
→ [ADR 0028](adr/0028-a-check-is-one-alert.md), [docs/checks.md](checks.md)

**Pending (`store.pending`).** Notifications decided but not yet accepted by
the notifier, in LSN order. Kept in every snapshot, so a restart still owes
them. Not the PENDING series state of a check (a series waiting out its
`for_duration`). → [ADR 0006](adr/0006-at-least-once-delivery.md)

**Physical hash.** The sha256 over a `.col`'s records as written, carried
in `COL_END` and named by its `SegmentCompacted`. Integrity of the file,
not authentication, and not reproducible by another writer. Not the chain
hash, which is over the logical records and stays the same through
compaction. → [ADR 0040](adr/0040-compacted-segments.md)

**Problem (`/status`).** Something that keeps gregoreo from doing its job,
recorded as a fact: a quarantined check (`check_quarantined`) or a
delivery that keeps failing (`delivery_failing`). `/status` answers 503
while one is open. Not a log line. → [ADR 0038](adr/0038-problems-are-facts.md)

**Quarantine (`CheckQuarantined`).** A check whose `apply` raised is taken
out of dispatch at that LSN, by a fact, so a restart quarantines it at the
same place; its open alerts stay open, frozen. Other checks and ingestion
carry on. → [ADR 0007](adr/0007-quarantine.md), [ADR 0038](adr/0038-problems-are-facts.md)

**Query process.** The planned second process (`gregoreo query`): dashboards
and the Prometheus query API, read-only over the segments, with a looser
SLA than `serve`. Not built yet. → [ADR 0032](adr/0032-serve-and-query-are-separate-processes.md)

**Record.** The WAL's unit: a header (`CHECKSUM | LEN | LSN | TYPE`, the CRC
seeded with the LSN and type) and a payload of at most 64 KiB. Every file of a tenant (`.seg`,
`.col`, catalog, audit) is a sequence of records.
→ [ADR 0002](adr/0002-wal-record-format.md)

**Replica (HA).** One member of an HA cluster, named by the replica label
(`__replica__` by default), which gregoreo strips before storing.
→ [ADR 0034](adr/0034-ha-pairs-a-leader-per-cluster.md)

**Retention.** Deleting old data at each roll: closed segments whose newest
sample is past the TTL, oldest first (never the newest closed one), and
over a disk limit the oldest ones regardless. `.col` and `.seg` alike.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**`RetentionForced` (forced deletion).** The fact written before a disk limit
deletes a segment within its TTL, so the log says why the data is gone.
→ [ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Retire (`retire_segment`).** The last step of a compaction: once its
`SegmentCompacted` is durable, reads switch to the `.col` and the `.seg` is
deleted. → [ADR 0040](adr/0040-compacted-segments.md)

**Roll.** Closing the active segment when it is full and starting a new
one, whose first records are a header and a snapshot. Retention and
compaction run after a roll. → [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md)

**Seal (`seal_compaction`).** A check before a compaction commits: the `.col`
ends in `COL_END`, and the hash it carries matches what the log wrote and
what the builder computed. A check only; the records were already synced
as they were appended. → [ADR 0040](adr/0040-compacted-segments.md)

**`.seg`.** A segment as WAL records, `wal/<start:020d>.seg`. The hot tail
is always `.seg`; older segments become `.col`.
→ [ADR 0025](adr/0025-segments-and-series-catalog.md)

**Segment.** A piece of the log, from a start LSN to the next segment's start,
deleted whole. Stored as a `.seg` or, once compacted, a `.col`; the same
records either way. → [ADR 0025](adr/0025-segments-and-series-catalog.md)

**`SegmentCompacted`.** The fact that commits a compaction: segment
`[start, end)` now lives as the `.col` with this physical hash. Synced and
audited (audit kind 12) before the `.seg` is deleted; at recovery it
decides which form holds. → [ADR 0040](adr/0040-compacted-segments.md)

**Series id (`SeriesId`).** A series' number, given once by its definition
(`SeriesDefined`); samples carry it instead of their labels. Never reused,
not even after a drop. → [ADR 0004](adr/0004-series-definitions-and-ids.md)

**Serve (`python -m gregoreo serve`).** The process that ingests, writes,
runs checks, delivers and compacts, for one tenant. The *write* side of
ADR 0032; the query process is the other.
→ [ADR 0039](adr/0039-the-disk-medium.md)

**Slice (compaction).** One posted item's share of a `.col`'s records (at
most 256 KiB), appended by the writer between two batches, so no batch
waits behind a whole segment's writes. → [ADR 0040](adr/0040-compacted-segments.md)

**Snapshot.** The store's derived state, written at the start of every
segment: check states, pending notifications, the delivery position, each
series' newest time, the last config, HA leaders, open problems. A restart
starts from the newest one and replays only the segment after it.
Samples are not in it. → [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md)

**Snapshot section.** One check identity's part of a snapshot: the bytes of
its state, from its type's codec. A check with a section is restored from
it; one without warms up from the hot tail.
→ [ADR 0027](adr/0027-snapshot-at-the-start-of-each-segment.md),
[`snapshot.py`](../gregoreo/domain/snapshot.py)

**Tenant.** One log, one config, one TTL: a data directory and the config
repo that goes with it. One `serve` per tenant. Two retention policies mean
two tenants. → [ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md),
[ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**Torn tail vs corruption.** A torn tail is a last record cut short by a
crash mid-write: recovery cuts it off, since it was never acknowledged.
Anything else that doesn't read as valid records is corruption: recovery
refuses (`WalCorrupted`, exit 65) and changes nothing.
→ [ADR 0003](adr/0003-sync-every-record-and-torn-tail-recovery.md)

**TTL (`Retention.ttl_ms`).** How long a tenant keeps its data, 15 days by
default (`"retention"` in `tenant.json`). Samples older than the wall clock
minus the TTL are refused at ingestion, skipped by reads, and deleted with
their segments at a roll. → [ADR 0029](adr/0029-retention-ttl-per-tenant.md)

**WAL (write-ahead log).** The log of every record, synced before anything
is acknowledged: the single source of truth. Everything else (checks,
snapshots, the catalog, the audit, `.col` files) is derived from it or is
it in another form. Today the segments in `wal/`.
→ [ADR 0001](adr/0001-wal-is-the-source-of-truth.md)

**Warm-up.** A check that starts without a snapshot section (a new
identity, a subscribe, a restart with no section for it) replays the hot
tail's samples to build its state. Decisions made during warm-up are
discarded, not delivered; a config-added check then announces where it
ended. → [ADR 0040](adr/0040-compacted-segments.md), "The hot tail";
[ADR 0026](adr/0026-config-from-the-repo-identity-and-config-applied.md)

**Writer thread.** The one thread that calls the store: it merges waiting
HTTP requests into batches and runs posted items (compaction steps) between
them. Only it changes the medium. → [ADR 0033](adr/0033-remote-write-ingestion.md),
[`writer.py`](../gregoreo/infrastructure/writer.py)
