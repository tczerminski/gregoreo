# Dropping series — design

- Date: 2026-12-11
- Status: approved (2026-12-11)
- Builds on: the retention, snapshots and hash-chained segments work
  (PR #2; ADR 0025–0029)
- Next project, designed separately: cold storage for closed segments
  (see "Later")

## Intent

Today every series that ever existed stays forever:

- in the catalog (ADR 0025: it only grows, and IDs are never reused);
- in every check's state and in the registry (its newest time), in RAM and
  in every snapshot.

So a tenant with series churn (pods, deploys) grows without bound. Worse,
`max_disk_bytes` counts the catalog. Once the catalog and the active
segment alone exceed the limit, every roll force-deletes every closed
segment (ADR 0029).

This project gives gregoreo a way to **drop a whole series**: its
definition, its state and its visibility. A drop is a **fact in the log**,
for audit. It happens in two ways:

- **(A) automatically**, for a series with no sample within the tenant's
  TTL: its data is already gone, and only its definition and state remain;
- **(B) on an operator's command**, for series matched by labels: their
  data disappears from reads at once, and from disk when retention deletes
  the segments holding it.

**An alert held open by a dropped series is closed by the drop itself,
with a record that says so** (the user's requirement). A receiver and an
auditor must be able to tell "closed because the series was dropped"
apart from "the value went back to normal". Without that, a host that
died at 100% CPU would look fixed: the Prometheus pitfall where a
disappearing series silently resolves its alert.

As in the rest of gregoreo, this is an educational project: every decision
gets an ADR and why-comments (ADR 0000). Correctness over speed (ADR 0022).

## Goals

1. One record kind, written to the WAL, drops series. Both (A) and (B)
   write it. It names the series, who dropped them (`ttl` or `operator`)
   and, for an operator, a free-text note.
2. A dropped series leaves the registry, every check and every read at the
   drop's LSN, the same way live, on replay and on restart from a snapshot.
3. If a dropped series was the last FIRING series of its alert, the alert
   goes to OK at the drop's LSN. The notification says that the drop
   caused it.
4. The catalog shrinks: a dropped series' definition leaves it once no
   retained segment can refer to the series.
5. Series IDs are still never reused, even after the highest one has been
   dropped and compacted away.
6. Every new recovery check has a refusal test, and every new write has
   failure tests. The full-replay vs snapshot-path state machine covers
   drops.

## Non-goals

- **Deleting a time range of a living series.** Only whole series (the
  user's choice). A range would need filtering on every read and replay,
  and an answer about the decisions those samples already made.
- **Rewriting closed segments to free disk at once.** A closed segment is
  immutable and hash-chained. A drop hides data immediately, but the disk
  is freed only when retention deletes the segment.
- A CLI for (B). This project ships the store API; the CLI comes with the
  disk medium.
- Cold storage (next project).

## Anti-goals

- **A drop changes a decision it shouldn't.** Apart from the alerts the
  drop itself closes, every decision is the same as without the drop. A
  dropped series in PENDING, or a FIRING one while other series of its
  group still fire, sends nothing.
- **An alert closed silently.** Every alert a drop closes has an
  `AlertTransition` with the drop as its cause, at the drop's LSN.
- **A series resurrected.** No crash, at any point, may bring a dropped
  series back after a restart.
- **A start refused for something the store did itself.** A crash
  between any two writes must leave a state that recovery accepts and
  completes.

## Constraints found in the code

- **Recovery treats a catalog entry the retained log contradicts as
  corruption.** That is why a drop must be a record and not a silent
  cleanup.
- **The catalog is the only source of definitions for series whose
  defining segment is gone.** Full replay of retained segments must still
  decode every sample in them.
- **`Medium` has no rename or replace**, and is meant to stay small and
  pluggable (ADR 0023). The coming object-storage medium has no atomic
  rename either.
- **The next series ID is `max(known IDs) + 1`** (`RecordBatch` in
  `domain/registry.py`). Dropping the highest ID would let it be handed out
  again.
- **The registry keeps each series' newest time** to refuse older samples.
  A dropped series loses that guard. That is safe: drop (A) needs the
  newest sample to be older than the TTL, and ingestion already refuses
  anything older than the TTL. For drop (B), a returning series is a new
  series with a new ID.

## Approaches (for shrinking the catalog)

1. **A new catalog generation, rewritten at a roll (chosen by the user).**
   A new file holds the header, every definition still needed, and an end
   marker. Once it is durable, the old file is deleted. Recovery uses the
   newest complete generation, and deletes a newer incomplete one and any
   older ones. This mirrors snapshots (SNAPSHOT … SNAPSHOT_END, newest
   complete wins), needs nothing new from `Medium`, and works on object
   storage.
2. **A `Medium.replace` operation** (temp file, fsync, rename, fsync of the
   directory). Recovery would be simpler, with always one catalog. The
   cost is a new atomic primitive every medium must provide and the
   in-memory medium must simulate, including a crash in the middle.
   Rejected.
3. **Definitions carried in segment snapshots instead of a catalog.**
   Rejected already in ADR 0025.

## Design

### The drop record

- New record type `SERIES_DROPPED` (next free code, 12). The domain event
  is `SeriesDropped(series_ids, reason, note, at)`:
  - `series_ids` are sorted and unique;
  - `reason` is `ttl` or `operator`;
  - `note` is the operator's text, `""` for `ttl`;
  - `at` is wall clock in ms, like `ConfigApplied.at` and
    `RetentionForced.at`: a fact about when, not something a replay
    decides again.
- One record per drop command, or per automatic sweep, split into several
  records if it would exceed the 64 KiB payload limit. A note that alone
  doesn't fit is refused before anything is written.
- **WAL first, then the catalog**, as for definitions (ADR 0025). The
  catalog learns of the drop, the drop's LSN with the series it names, so
  that a restart after the drop's segment is gone can't resurrect the
  series from the catalog. As with definitions, the catalog may lag the
  WAL (recovery appends what it lacks), never lead it.

### Its effect (one code path for live, replay and restart)

- **Registry:** the series is forgotten (labels, samples in RAM, newest
  time). A later sample with the same labels defines a new series with a
  new ID. So two definitions with the same labels become legal, provided
  the older one was dropped before the newer one was defined. Today the
  registry refuses that (`DuplicateSeries`), and recovery must accept it
  only in that order.
- **Checks:** the series leaves the check. If it was FIRING and its group's
  firing count drops to 0, the check emits an `AlertTransition` FIRING → OK
  at the drop's LSN, with:
  - `timestamp` = the record's `at`;
  - `series_id`/`labels` = the dropped series;
  - `value` = None;
  - **`cause` = `series_dropped`**.
- **Reads** (`latest`, etc.) go through the registry, so the series'
  samples in retained segments are invisible from the drop on.
- **Snapshots** written after the drop don't contain the series.
- **Order with other decisions at one LSN:** a drop is one record, and its
  closings are ordered within it by (identity, group), like other
  decisions at one LSN.

**`AlertTransition.cause`** is my call, for you to check. It is a new
field: `sample`, `config` or `series_dropped`. Today a receiver can only
infer the cause from `value is None`, which also covers config
announcements. Audit needs it explicit. The dedup key (check, version,
group, lsn) doesn't change: one record makes one decision per group. The
field is also encoded wherever pending transitions are (snapshot codec,
fuzzing).

### Drop (A): automatic, by TTL

- At every roll, after retention, the store drops every series whose
  newest sample time is older than `wall clock − TTL`, with reason `ttl`.
  "Newest sample time" is the registry's, the one it keeps after eviction.
- A tenant without a TTL never drops automatically.
- Running at the roll, like the rest of retention, means a series may
  outlive its TTL by up to one segment's time (ADR 0029 has the same
  caveat).

### Drop (B): by the operator

- `TimeSeriesStore.drop_series(matcher, note) -> list[tuple[SeriesId, Labels]]`
  drops every series the matcher selects, with reason `operator`. The
  matcher uses the same exact label equality as checks.
- An **empty matcher is refused**: it would drop everything, and that
  should never be one typo away (my call).
- If nothing matches, nothing is written and the result is empty.

### Shrinking the catalog: generations

- **Files:** `series.<LSN, 20 digits>.catalog`, where LSN is the log's end
  when the generation was started. It replaces today's single
  `series.catalog`, with no compatibility with the old layout (as with the
  WAL before, there are no users to migrate).
- **Layout:** `CATALOG_HEADER(log_id, next_series_id)`, the base entries
  (definitions still needed, and drops whose definitions are still
  needed), `CATALOG_END(count, hash)`, then entries appended while this
  generation is current (new definitions, new drops).
- **`next_series_id` in the header** keeps IDs from being reused. Recovery
  takes the next ID as the larger of the header value and the highest
  known ID + 1.
- **When a definition can leave:** once retention has deleted the segment
  holding its series' `SERIES_DROPPED` record. Every sample of the series
  is in that segment or an older one, so no retained segment can refer to
  it any more. The drop entry leaves with it.
- **When a generation is written:** at a roll, after retention, if at
  least one definition can leave. Order: the new generation is written in
  full and synced, then the old file is deleted. Then the current
  generation is switched.
- **Recovery:**
  - take the newest generation with a `CATALOG_END`;
  - a newer one without it is a crash during the rewrite, so delete it;
  - older ones are a crash before the old file's delete, so delete them;
  - no complete generation, but files present, is corruption;
  - as everywhere since ADR 0027, nothing is deleted until every check
    has passed.
- **Disk limit:** `TenantLog.size()` keeps counting the catalog, and it
  now shrinks, so the degenerate case from ADR 0029 goes away for churn
  that drops series.

### Recovery checks to add (each with a refusal test)

- A drop names a series the log or catalog never defined.
- A series is dropped twice.
- A definition repeats the labels of a series that wasn't dropped before
  it.
- A sample of a dropped series appears after its drop.
- A snapshot after a drop still holds the dropped series.
- The catalog has a definition with no drop whose segments are all gone
  (legal, as today), or one whose drop entry the retained log contradicts
  (corruption).
- A generation's `CATALOG_END` count or hash doesn't match its base
  entries.
- Next ID below `max(ID) + 1`.

## The audit log (added with the user after Task 2)

A drop's `SERIES_DROPPED` record ages out with its segment, so the WAL
can't be the audit trail. The same goes for every fact in it. The user
decided on a separate, compact, append-only **audit log**. It holds every
domain event **except raw data**, and that includes events that don't
exist yet (escalations).

**What goes in.** Every record reads on its own, with labels instead of
bare IDs, because IDs mean nothing once the catalog is compacted.

| Event | Audit record |
|---|---|
| `AlertTransition` (trigger / resolve) | check, version, group, from/to, LSN, time, cause, and the deciding sample (series labels, value); for a drop's closing, the drop's reason and note instead of a sample |
| `ConfigApplied` | sha, identities, at |
| `CheckRemoved` | check, version, LSN |
| `SeriesDropped`, operator | at, note, and the labels of every dropped series |
| `SeriesDropped`, TTL | at, count, lowest and highest ID (compact: no labels) |
| `RetentionForced` | start, end, reason, at |
| `Delivered` | each delivery: check, version, kind, LSN, state, group, recipient, channel, target, reference, at |

Left out: `SampleAppended` and `SeriesDefined`, the raw data.

**Future events are in by default.** One table, `AUDITED`, maps each
`DomainEvent` type, plus `AlertTransition` and `CheckRemoved`, to its audit
encoder. A second set, `DATA_EVENTS`, holds the two left out. A test checks
that every member of the `DomainEvent` union is in exactly one of them. So
a new event type without an audit encoding fails the build instead of
being skipped silently.

**Mechanics:**
- **File:** `audit.log`, in the existing record format: CRC per record,
  torn tail cut on recovery. It begins with `AUDIT_HEADER(log_id)` and is
  then a sequence of `AUDIT` records, each `SOURCE_LSN u64 | KIND u8 |
  body`. `SOURCE_LSN` is the LSN of the WAL record, or of the decision,
  that the entry came from.
- **When it is written:** on the live path, right after the WAL record (or
  the batch that made the decisions) is durable and before the caller
  hears of it, synced. A batch with no decisions writes nothing here. The
  order is WAL first, then the audit. The audit may lag the WAL by the
  last batch (after a crash) and never leads it.
- **Catching up after a crash:** the store re-derives decisions from the
  retained log (the active segment from its snapshot) and appends those
  whose `SOURCE_LSN` is above the audit's last one. That is idempotent by
  LSN.
- **Never behind across a roll:** a roll happens only after the batch's
  audit entries are durable. So everything a deleted segment held is
  already in the audit. `delete_segment` still checks that the audit's
  last `SOURCE_LSN` is at or past the segment's end, and raises explicitly
  if it isn't (ADR 0019: retention never drops what isn't archived yet).
- **Retention:** none. gregoreo never deletes the audit. Moving it to cold
  storage is part of that project.
- **Reading:** `TimeSeriesStore.audit() -> Iterator[AuditEntry]` (decoded
  entries, in order), for tests now and a CLI later.
- **Recovery refusals**, each with a refusal test:
  - a header from another log;
  - `SOURCE_LSN` not ascending (equal is allowed only for several
    decisions of one sample, and for a drop's closings);
  - an audit that leads the WAL (`SOURCE_LSN` past the log's end);
  - an unknown kind;
  - a damaged body.

## Testing

As in the retention work: tested like SQLite (ADR 0024).

- 100% branch coverage, also without the fuzz file.
- `for_each_failure` over every new write and delete: the drop record, its
  catalog entry, a generation's write and the old generation's delete.
- The full-replay vs snapshot-path state machine gains drops, (A) and (B),
  and catalog rewrites. Its retention variant gains dropping by TTL.
- Fuzzing for the new decoders (drop record, catalog header, catalog end).
- A marble diagram in `docs/checks.md` for an alert closed by a drop, pinned
  by a test like every other diagram there.

## Documentation

- **ADR 0031:** the audit log.
- **ADR 0030:** dropping series. The record, (A)/(B), the closing with
  `cause`, catalog generations, IDs not reused.
- **ADR 0025:** status refined by 0030 ("it only grows" no longer holds).
- **ADR 0029:** the disk-limit caveat about the catalog points to 0030.
- `docs/checks.md` and the README.

## Left to the builder

- The branch: on top of `retention-snapshots` (PR #2), or on `master`
  once that is merged.

- Exact struct layouts of the new records, within the existing record
  format.
- How many tasks, and their order. Suggested: record and effect first,
  then (B), then (A), then catalog generations.
- Whether `drop_series` takes a batch of matchers (one is enough for now).

## Later

- **Cold storage.** Closed segments move to cheap remote storage, and only
  the active segment (plus the catalog) stays on local disk. The why is
  disk cost. Slower reads of old data (dashboards, perhaps from a separate
  gregoreo for dashboards) and slower starts are acceptable. This refines
  ADR 0019: cold storage is part of the log within the TTL, which
  gregoreo reads back, unlike archive plugins. It conflicts with ADR
  0029's "the newest closed segment stays" (it is there for warm-up).
  Catalog generations (approach 1) were chosen partly because they need
  no rename.
- Deleting a time range of a series, if ever needed.
