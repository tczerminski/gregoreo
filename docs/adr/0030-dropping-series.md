# 30. Dropping series: a record in the log, and the alerts it closes say so

- Status: Accepted;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): no delivery round
- Date: 2026-12-11
- Refines: [0025](0025-segments-and-series-catalog.md) (the catalog also
  holds drops, and shrinks through generations),
  [0029](0029-retention-ttl-per-tenant.md) (the disk limit's catalog
  caveat), [0028](0028-a-check-is-one-alert.md) (an alert can be
  closed by a drop, not only by a sample or a config)

## Context

Every series that ever existed stayed forever: in the catalog (ADR 0025:
IDs are never reused, and the catalog only grows), in every check's state
and in the registry, in RAM and in every snapshot. A tenant with series
churn (pods, deploys) grows without bound, and an operator had no way to
remove a series written by mistake (a label with a request ID in it, say).

An alert held open by such a series is the hard part. If the series just
disappeared, its alert would either stay FIRING forever (nothing samples
the series again) or, as in Prometheus, resolve as if the problem were
fixed: a host that died at 100% CPU looks healthy. A receiver and an
auditor must be able to tell "closed because the series was dropped" from
"the value went back to normal".

## Decision

### The record

- **One record kind drops series: `SERIES_DROPPED` (record type 12)**, for
  the domain event `SeriesDropped(series_ids, reason, note, at)`. The IDs
  are sorted and unique, and never empty; `reason` is `ttl` or `operator`
  (codes 0 and 1, a table in event_log.py, not the enum's values); `note`
  is the operator's free text (who, why), `""` for `ttl`; `at` is wall
  clock in ms, like `ConfigApplied.at` and `RetentionForced.at`: a fact
  about when, not something a replay decides again.
- **One record per command, split if it doesn't fit.** A drop of more
  series than fit 64 KiB (8,000 or so) is cut into several records, each a
  whole `SeriesDropped` of some of the series, in ID order, each synced
  before the next. A crash between two leaves a log that is true: some
  series are gone, a second command drops the rest. A note too big to
  leave room for a single series is a `ValueError` before anything is
  written.
- **Its effect is one code path for live, replay and restart.** At the
  drop's LSN the registry forgets the series (labels, samples in RAM,
  newest time), every check stops tracking it, the store removes its
  route, and reads (`latest`) no longer see it.

### WAL first, then the catalog

- Each `SERIES_DROPPED` record is followed by a **`CATALOG_DROPS` entry**
  (record type 13, catalog only): `DROP_LSN u64 | COUNT u32 | COUNT ×
  SERIES_ID u64`, the LSN of the record and the series it names. Once
  retention deletes the record's segment, this entry is what keeps the
  catalog's definitions of those series from bringing them back.
- **The order is the one of definitions (ADR 0025): the WAL record, then
  the catalog entry, then dispatch, then the caller.** A crash in between
  leaves a catalog that lags the WAL, which recovery repairs from the
  record, never one that leads it, which recovery could not tell from
  corruption. Per record, so a split drop's records are each cataloged or
  repairable.
- **A drop whose segment is gone is no event at all.** Its series'
  definition came before it, so it was deleted too: at the first retained
  LSN the series doesn't exist. Recovery and `read()` (now `replay(start)`,
  ADR 0042) replay neither its
  catalog definition nor its drop, so the registry, the checks and every
  projection never hear of it, which is the truth of the log from there
  on. The `SERIES_DROPPED` record aged out with its segment, as a
  `RetentionForced` does (ADR 0029, "Forced records age too"); the audit
  log keeps the drop past the TTL (ADR 0031). The catalog
  still keeps the definition and the entry, to keep the series dropped and
  to be checked: recovery holds them to the same rules as the segments'
  events (the drop names series defined before it, none dropped twice).
  Their IDs still count: the log reports the next free ID
  (`next_series_id`) and the store restores the registry's counter from
  it, so a dropped series' ID is never handed out again even when nothing
  replays its definition.
- **In a retained segment the record must agree with its entry**, or the
  entry may be missing, and is appended once every check has passed.
  `delete_segment` refuses a segment whose drop the catalog lacks.

### The closing, and `cause`

- **If a dropped series was the last FIRING series of its alert, the
  alert goes to OK at the drop's LSN**, with `timestamp` = the drop's
  `at`, the dropped series' ID and labels, `value = None`, and
  **`cause = series_dropped`**. A dropped series in PENDING, or a FIRING
  one while others of its group still fire, sends nothing. The dedup key
  (check, version, group, lsn) is unchanged: one record makes one
  decision per group. One drop's closings go out ordered by the store's
  rule for every decision at one LSN: closings first, then identity, then
  group.
- **`AlertTransition.cause` is a field: `sample`, `config` or
  `series_dropped`.** Before, a receiver could only infer "no sample
  decided this" from `value is None`, which config announcements share.
  An inferred property would give two causes one signal, and the next
  cause too; a field says it, is checked against `value` (a value exactly
  when a sample decided) and is encoded wherever pending notifications
  are (the snapshot codec). Not in `Delivered` records: a delivered
  decision's cause is the record at its LSN, which the log has.

### What can be dropped, and how

- **Whole series only.** Deleting a time range of a living series would
  need filtering on every read and every replay, and an answer for the
  decisions those samples already made. Nobody needs it yet.
- **`TimeSeriesStore.drop_series(matcher, note)`**, with the same exact
  label matching as checks, drops every series the matcher selects (also
  one whose samples retention evicted from RAM) and returns them, in ID
  order. **An empty matcher is refused** (`ValueError`, nothing written):
  it would drop every series, which should never be one typo away. A
  matcher that selects nothing writes nothing and returns `[]`. One store
  helper writes, dispatches and queues every drop, so drops by TTL take
  the same path.
- **The disk space is freed later, not at once.** A drop hides the data
  immediately; the bytes go when retention deletes the segments holding
  them (ADR 0029). A closed segment is immutable and hash-chained (ADR
  0027): rewriting it to cut a series out would break the chain and need
  a new atomic primitive on every medium.

### (A) By TTL: at the roll

- **At every roll, after the segment deletes and before the registry
  evicts, the store drops every series whose newest sample time is before
  `wall clock - TTL`**, with reason `ttl` and an empty note, in one
  `SeriesDropped` (the log splits it if it is too big). None past the TTL
  writes nothing. A tenant without retention never drops by itself. The
  comparison is ADR 0029's: the registry's newest time per series, which
  it keeps also after evicting the samples, against the wall clock.
- **The drop is decided on the live path only.** It reads the wall clock,
  which a replay must not: recovery applies the `SeriesDropped` records
  the log holds and decides nothing, so a store restarted after a long
  pause drops at the first roll after the start (never at the start
  itself: its last step is a delivery round, and a start never rolls, ADR
  0042), and a restart from a snapshot and a full replay cannot disagree. The decision is a fact in
  the log from then on. Options were deciding again at the end of a
  recovery (a start would then write, and the same log would give
  different states on different days), a timer or a scan per append (a
  thread the store has none of, or a cost on every batch) or the roll
  (chosen): the cadence of the rest of retention, one pass over the
  registry per segment.
- **A series can outlive its TTL by up to one segment's time**, as a
  segment can (ADR 0029): the pass runs at a roll, and a quiet tenant rolls
  rarely. A closing it causes goes out in the same pass: one more delivery
  round after the retention pass, which never rolls, so it cannot recurse.
  A tenant that stopped writing does not keep a dead alert FIRING.
- **An alert held open by such a series is closed with cause
  `series_dropped`**, like any drop's: a host that went quiet at 100% CPU
  is not reported as recovered.

### The catalog shrinks: generations

- **The catalog is a sequence of generation files**,
  `series.<LSN, 20 digits>.catalog`, where LSN is the log's end when the
  generation was started; a new log's first is `series.00000000000000000000.catalog`. It
  replaces ADR 0025's single `series.catalog`, with no compatibility (no
  log written with it exists).
- **A generation is `CATALOG_HEADER`, its base, `CATALOG_END`, then what
  is appended while it is current.** The header (record type 9) is
  `LOG_ID (16 bytes) | NEXT_SERIES_ID u64`. The base is the definitions
  and drop entries still needed, as `DEFINITIONS` and `CATALOG_DROPS`
  records in LSN order. The end (record type 14) is `COUNT u32 |
  SHA-256`, the number of base records and their hash, each hashed as a
  segment's records are (`LSN | TYPE | LENGTH | payload`). New
  definitions and drops are appended after the end, as before.
- **A definition leaves once the oldest retained segment starts after
  its series' drop** (`DROP_LSN < S`), and the drop entry leaves with it.
  Every record of a series lies at or before its drop, so by then no
  retained segment holds anything of the series, and nothing on the
  medium needs its definition to be read. Earlier, a retained segment
  would hold samples recovery could not decode. Until then the series is
  kept dropped by the entry, as described above.
- **A generation is written at a roll, in the retention pass**, after the
  segment deletes and the TTL drops and before the registry evicts, and
  only if at least one definition can leave (`TenantLog.compact_catalog`;
  the log keeps its drop entries' LSNs in memory, so knowing that reads
  nothing). The new file is written in full, each record synced, then the
  log switches to it, then the old file is deleted.
- **`NEXT_SERIES_ID` in the header keeps IDs from being reused** once the
  highest one has left: nothing else on the medium would say it was
  handed out. The store passes its registry's counter. Recovery takes the
  next ID as the larger of the header's and one above every ID it met,
  and the store restores the registry's counter from that.
- **Recovery uses the newest generation that has its end.** A newer one
  without it is a crash while it was written, and older ones a crash
  before the old file's delete: both are deleted, but only once every
  check has passed, as torn tails are cut (ADR 0027; since ADR 0038 the
  repairs wait for `finish_recovery()`, after the store's own refusals
  too). It refuses
  (`WalCorrupted`, the medium left as found):
  - generation files without a complete one (the one exception: no
    segment and only the first generation, a crash creating the log,
    which starts again);
  - an end whose count or hash doesn't match the base;
  - a header whose next ID is not above every ID in the base;
  - a generation of another log, the partial newer one included;
  - a definition after the generation's start with an ID below the
    header's next ID: an ID compacted away handed out again.
- **The disk limit gains from it** (ADR 0029): `TenantLog.size()` counts
  the catalog, which now shrinks as dropped series leave, so churn whose
  series the TTL drops levels off instead of growing until every roll
  deletes every segment.

### IDs are never reused

- The registry counts IDs (`next_id`, one above every ID ever applied,
  dropped or not) instead of taking `max(ID) + 1`, which would hand the
  highest dropped ID out again; a `Delivered`, a snapshot or a reader
  holding the old ID would then mean another series. The labels of a
  dropped series may be defined again, as a new series with a new ID.
- **Forgetting a dropped series' newest time is safe**, though it was the
  out-of-order guard for those labels. A drop by TTL needs that newest
  sample to be past the TTL, and ingestion already refuses anything past
  it (ADR 0029); after an operator's drop, a returning series is a new
  series with a new ID, with no history to be out of order against.
- **Recovery refuses a log that contradicts this** (`WalCorrupted`, the
  medium left as found): a definition whose ID is below one handed out
  before; a definition repeating the labels of a series not dropped before
  it; a sample of a series after its drop; a drop of a series never
  defined, or one dropped twice; a catalog drop entry naming other series
  than its record, or with no drop record at its LSN in the retained log.
  A snapshot taken after a drop that still holds the series (in a check's
  section or in the newest times) is refused by the store as damage in the
  snapshot, which the composition root reports as `WalCorrupted`.

## Options

- **A record, or a silent cleanup.** Recovery treats a catalog entry the
  retained log contradicts as corruption, so a series that just vanished
  from the catalog would read as damage; and a drop is a fact an audit
  must find. A record (chosen).
- **A tombstone sample, or a record of its own.** A sample belongs to one
  series and the out-of-order guard reads it; a drop of thousands of
  series would be thousands of entries; a sample has no place for a
  reason and a note. A record of its own (chosen).
- **How a receiver learns the cause.** Inferred from `value is None` (two
  causes, one signal), a separate notification type (every consumer of an
  OK would have to handle a second kind of OK), or a field on the
  transition (chosen).
- **Where recovery's checks live.** In the registry, which raises for most
  of them (`UnknownSeries`, `DuplicateSeries`, right for code that passes
  a bad event), translated by the store (the application would have to
  know the infrastructure's error) or by the composition root (it would
  also call a bug elsewhere corruption); or in the tenant log, which knows
  the events came from a medium and checks them before the store acts on
  any (chosen). The registry keeps its own refusal of an ID below its
  counter as a guard for code paths that never read a medium.
- **The catalog entry's content.** The whole record (reason, note, time: a
  second copy of the audit trail, which ADR 0019's plugins are for) or
  which series and where (chosen): enough to keep them dropped.
- **How the catalog shrinks.** Three options:
  - **Generations (chosen).** A new file with what is still needed,
    closed by an end marker; once it is durable the old file goes, and
    recovery takes the newest complete one. The pattern of `SNAPSHOT_END`,
    and it needs nothing new from `Medium`, so it fits the coming object
    storage, which has no atomic rename. The cost: recovery must handle
    two files after a crash, and pick.
  - **`Medium.replace`** (write a temporary file, fsync, rename, fsync the
    directory). Always one catalog, so a simpler recovery; but a new
    atomic primitive every medium must provide and the in-memory medium
    must simulate, its crashes included, kept small since ADR 0023.
  - **Definitions carried in segment snapshots instead of a catalog.**
    Already rejected in ADR 0025: one place listing every series,
    independent of snapshots.
- **When a definition may leave.** As soon as its series is dropped (a
  retained segment would then hold samples of a series recovery can't
  decode), or once the segment holding its drop is deleted (chosen).
- **Where the next ID lives.** Derived from the entries alone (lost once
  the highest ID leaves), a file of its own (a second stateful file to
  keep in step), or the generation's header (chosen): written with the
  base it is checked against.
- **What a drop whose segment is gone replays as.** A `SeriesDropped` with
  stand-ins for what the entry lacks (the first take: a made-up fact, an
  operator's drop reported as a TTL drop at time 0, which an audit
  projection would take as true); the entry widened with reason and time
  (a second copy of the record, replayed to projections that never heard
  of the series); the event given to checks and the registry but not to
  plain projections (two views of one log); or nothing, with the series'
  definition skipped too and its ID still counted (chosen). The trade-off:
  a projection that starts after the drop's segment is gone never learns
  the series existed, as with anything else retention deleted.

## Consequences

- **Receivers see a new kind of OK.** `docs/checks.md` ("An alert closed
  by a dropped series", and a fourth item under "What a receiver must
  handle") asks them to present it differently from a recovery: the
  problem may not be fixed, only no longer observed.
- **A drop's record in the WAL lasts as long as its segment.** After that
  the catalog knows only which series went, and where; the permanent
  trail is the audit log (ADR 0031).
- **The catalog no longer only grows.** It holds what retained segments
  and live series need, and the next ID. The counter that keeps IDs from
  being reused is rebuilt from the generation's header and the entries,
  those it no longer replays included, so it survives restarts and
  compactions. The `EventLog` port gained `next_series_id()` (a log that
  replays every definition it wrote says 0) and `compact_catalog()`.
- **The catalog is not an audit trail.** A dropped series leaves it with
  its drop; what was dropped, and why, outlives that only in the audit log
  (ADR 0031).
- **A check subscribed after a drop warms up without the dropped series**:
  while the drop's segment is retained it replays the drop, after that it
  never sees the series at all.
- **Tested like SQLite (ADR 0024):** a refusal test per recovery check,
  every write of a drop under `for_each_failure` (the record, its catalog
  entry, a split drop's records, the delivery round and a roll after it),
  and every write and delete around a compaction (the new generation's
  records, the old file's delete); the `CATALOG_DROPS`, catalog header and
  `CATALOG_END` decoders fuzzed; drops in the state machine that compares
  a restart from snapshots with a full replay (the same notifications,
  check states and bytes), and drops by TTL and compactions in its
  retention variant, whose catalog holds the same entries but those that
  left.

## Amended 2026-12-24: what a crash cannot leave is refused

ADR [0078](0078-a-log-that-lost-data-is-refused.md) narrows two rules above:

- "The entry may be missing, and is appended" holds for a drop in the active
  segment. In a closed one a missing entry is damage.
- A generation later than 0 without a segment that has a whole snapshot is
  refused, finished or not, also when generation 0 is whole beside it.

## Amended 2026-12-25: no delivery round

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)), so the second
round after a retention pass that dropped series is gone. What the drop closes is owed when the
call that dropped returns.
