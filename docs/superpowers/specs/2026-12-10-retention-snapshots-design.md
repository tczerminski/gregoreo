# Retention, snapshots and WAL truncation — design

- Date: 2026-12-10
- Status: draft, for approval
- Scope: "project 1" of the retention work. Downsampling and multi-tenancy
  come later and are only designed for here, not built.

## Intent

Today the WAL is one file that grows forever, the registry keeps every
sample in RAM forever, and startup replays the whole log. gregoreo is meant
to run for months as one box for alerting, so it needs:

- **retention**: raw data lives for a per-tenant TTL, then the disk and the
  RAM it used are given back;
- **snapshots**: the state that can't be rebuilt once old data is gone
  (checks' state, owed notifications) survives without the history it was
  computed from;
- **WAL truncation**: old parts of the log are deleted without ever losing
  a decision or making one differ from what a full replay would make.

gregoreo is mainly an educational project. Every step is a decision worth
understanding: each gets an ADR and why-comments in the code, as the
project already does (ADR 0000).

Per ADR 0022 the goal is correctness, not speed: plain data structures,
no optimization unless something is asymptotically broken.

## Goals

1. The WAL is a directory of segments; old segments can be deleted.
2. Series definitions survive the deletion of the segment that held them.
3. Check configuration comes from YAML in the user's repo; what was applied
   and when is a fact in the log.
4. Startup restores checks from a snapshot instead of replaying from LSN 0.
5. Segments older than the tenant's TTL are deleted; samples older than the
   TTL leave RAM.
6. An optional per-tenant disk limit forces deletion before the TTL, and the
   log says so.

## Non-goals (this project)

- Downsampling, range queries, dashboards (next project; see "Later").
- Several tenants in one process (next project). The on-disk layout is a
  tenant directory from day one so that project only adds a layer.
- Archive plugins. Their blocking rule is designed (ADR 0019), not built.
- Runtime config reload. Config is read at startup.
- Rolling segments by age. Segments roll by size only (decided: no benefit
  without a "deleted within N days" guarantee; can be added later).
- Label-based retention. TTL is per tenant; a tenant needing two TTLs is two
  tenants.

## Anti-goals (failure even if it "works")

- **Retention changes a decision.** A store with retention must make exactly
  the decisions a store replaying the full log would make.
- **A moment with no durable copy of something.** Every step writes the new
  copy durably before deleting the old one.
- **Silent loss.** Anything deleted before its TTL is recorded in the log.
- **Checks doing historical analysis.** Checks judge the system *now*.
  Long-range analysis (a quarter, a year) is for dashboards over downsampled
  data, never a check's job.

## Decisions taken with the user

### Principle: gregoreo stores facts and state, not configuration

- **Configuration** (checks; later schedules, escalation policies, routing
  rules) is the user's intent. Its source of truth is YAML in the user's
  repo. gregoreo loads it and keeps it in memory.
- **Facts** came from outside and can't be rebuilt elsewhere: samples and
  series definitions (a series is defined by data, not by the repo).
- **State** is what gregoreo computed or did: check state, deliveries,
  later acknowledgements and escalation progress. It lives in the WAL and in
  snapshots.

### Tenant directory layout

```
<data>/<tenant>/
  wal/<start-lsn, 20 digits>.seg     # segments, named by their first LSN
  series.catalog                     # series definitions (second source of truth)
```

In this project the store's directory *is* one tenant's directory. Nothing
is shared between tenants: a tenant can be moved, copied or deleted as a
directory. Tenants are the unit of sharding (ADR 0020): a tenant gets a
dedicated instance or shares one.

### Segmented WAL

- A segment is a file of WAL records in the existing format (ADR 0002,
  0003). A segment rolls over when it reaches a size limit (default 64 MiB,
  configurable; tests use tiny limits).
- **The LSN stays the global byte offset** across all segments ever
  written. A segment's file name is the LSN of its first byte; a record's
  position in its file is `lsn - start`. Nothing that holds an LSN today
  (transitions, deliveries, quarantine) changes meaning.
- Torn-tail rule (ADR 0003) applies to the newest segment only. A closed
  segment is immutable; an invalid record in one is corruption.

### Series catalog — a second source of truth (user's choice)

- Every `SeriesDefined` is written to the WAL first (synced, as today), then
  appended to `series.catalog` (synced).
- **Recovery reconciles**: any definition found in a retained segment but
  missing from the catalog is appended to it before anything else happens.
  The catalog can never be ahead of the WAL, only behind.
- The catalog uses the same record format (CRC, LSN-as-offset within the
  catalog, torn-tail recovery), so there is one corruption story.
- It only grows. Dead series stay (IDs are never reused). The next series ID
  is `max(catalog) + 1`. Cleaning up dead series is future work.
- A segment may be deleted only after the catalog holds every definition in
  it. Recovery reconciles before retention ever runs, so this holds by
  construction; it is still asserted.
- Considered and rejected by the user: carrying live definitions forward in
  each segment's snapshot, which would have kept the WAL the only source of
  truth. ADR 0018 requires its own ADR for this file; it gets one.

### Configuration from the repo

- The user's config will be YAML. **For now it is JSON** (user's decision:
  `json` is in the standard library, so gregoreo keeps no runtime
  dependencies; YAML comes with the rewrite or when it is worth a
  dependency). Files in a config directory: one tenant file (retention
  settings) and check definitions (`ThresholdCheck`, `NOfMCheck` for now).
  The structure is designed so schedules, escalation policies and routing
  rules can be added as more entity kinds, and so that switching the parser
  to YAML changes nothing else.
- **Checks built in code stay valid** (builder's call). The store
  constructor still accepts check objects, as tests and benchmarks do; the
  JSON loader only builds those objects.
- **Content hash per check**: SHA-256 of the *built, validated* check's
  normalized definition (type, name, matcher and every parameter, as typed
  values, keys sorted), exposed by each check type. Not a hash of the file
  text or of the parser's output: a comment, indentation or parser change
  (JSON today, YAML later) is not a new version, and a check built in a test
  hashes the same as the same check loaded from a file.
- **`ConfigApplied(sha, at)`** is a new domain event written to the WAL when
  the config is loaded and differs from the last applied one. `sha` is the
  repo's commit SHA (passed in by whoever deploys: later the operator, now a
  CLI flag, or read from `.git`); for an uncommitted tree it is `dirty`
  plus the content hash. `at` is wall clock, like `Delivery.at`.
  **`ConfigApplied` carries the set of identities and is written whenever
  that set changes**, with `sha = ""` when no commit is known (checks built
  in code). Revised with the user during planning: closing and announcing
  transitions need an LSN, and code-built checks change identity too. A
  store with no checks and no earlier `ConfigApplied` writes none.
- Why both identifiers:
  - the content hash keys snapshots: a commit that doesn't touch a check
    must not invalidate that check's snapshot;
  - the commit SHA answers audits: a transition's LSN -> the last
    `ConfigApplied` before it -> `git show <sha>:<file>`. (Transitions
    carry the content hash for identity, see below, not the SHA.)
- Supersedes the earlier idea of `CheckDefined` events and check
  definitions in the catalog.

### A check's identity is its name and its content hash (user's decision)

- A changed check is, for the system, a **new check**: the old identity is
  removed and a new one added. Same name, new hash, new identity.
- **Removing an identity closes its open alerts.** When a loaded config no
  longer contains an identity that has series in PENDING or FIRING (known
  from the snapshot or the live state), each such series gets a transition
  to OK whose LSN is the `ConfigApplied` event's. Receivers are never left
  with an alert nobody will ever resolve, and the audit trail says why: the
  commit in `ConfigApplied` removed or changed the check.
- **Revised with the user after Task 4: removing an identity sends one
  check-level closing, not one per series.** A removed check is gone with
  its matcher, so gregoreo can't know every series it had open (a FIRING
  notified just before a crash may have no durable `Delivered`). Instead it
  sends a single "check removed, close all its alerts" notification for the
  identity, positioned at the `ConfigApplied` LSN, naming no series and no
  causing sample. Receivers close whatever they hold open for that identity
  and ignore it if they hold nothing: **receivers must tolerate a resolve
  without a trigger**, the same family as tolerating duplicates under
  at-least-once. It depends only on the log (the identity sets of
  consecutive `ConfigApplied` events), not on the current config.
- **A new identity announces where its warm-up ended** (my call, following
  from the above). Its warm-up decisions are discarded as `subscribe` does
  today, but every series that ends warm-up in FIRING gets an OK -> FIRING
  transition at the `ConfigApplied` LSN. Without it, editing a check while
  its problem is still happening would send "resolved" for the old identity
  and then stay silent.
  Consequence worth knowing: an edit to a check that is firing shows up
  downstream as resolve + fire, two notifications. That is the honest
  outcome of "a changed check is a new check".
- **Transitions carry the identity**: `Transition` and `Delivery` gain the
  check's content hash next to its name, so (check, hash, series, lsn)
  identifies a transition and two identities sharing a name never
  deduplicate each other.
- Name uniqueness (today's rule) applies within one loaded config. A name
  being replaced is not a duplicate.

### A check is one alert; `independent_by` splits it (user's decision, after Task 5)

Explained with marble diagrams in `docs/checks.md`.

- **Evaluation stays per series**: state, `for_duration`/`resolve_for`
  clocks and warm-up belong to one series' history. A shared state would
  add up samples of different series into a duration no series held.
- **The alert is per check** by default: FIRING when the first series of
  the check enters FIRING, OK when the last firing series leaves it.
  Series joining or leaving while the alert is firing send nothing; PENDING
  series don't open the alert. Users who want separate alerts define
  separate checks, or list labels in **`independent_by`**: one alert per
  combination of those labels' values (a missing label counts as empty).
  `independent_by` is part of the check's definition, so of its identity.
- **Notifications, `Delivered` and `OpenAlerts` move to the alert level.**
  An alert's notification is keyed (check, version, group, lsn), where
  group = the `independent_by` label values and lsn = the sample that
  changed the alert's state; it carries that causing series, labels and
  value as context. `CheckRemoved` is unchanged (already per check). A new
  identity announces per group that ends warm-up firing.
- Why not Alertmanager-style grouping after the fact: here the labels
  decide what an alert *is*, in the write path, so the log holds alert
  decisions with LSNs, deduplicable and replayable; grouping at send time
  would leave per-series decisions as the facts and the alert as a
  derived, unlogged view.
- Order: Task 6 (snapshots) finishes as briefed; Task 6b changes the
  notification level and the codecs it touches; then retention.

### Snapshots at the start of every segment

- When a segment rolls over, the new segment begins with a snapshot: the
  state at that LSN, as one or more `SNAPSHOT` records closed by a
  `SNAPSHOT_END` record. (One record is capped at 64 KiB; a snapshot of
  many checks spans many.) Only after `SNAPSHOT_END` is durable does the
  segment accept events.
- **Why at the start, not the end**: the snapshot needed to delete segment N
  is the state *after* N. Written at the end of N, it would be deleted with
  N. At the start of N+1 it is in the file that stays; every segment is
  self-contained (starting state + what happened since).
- Contents:
  - per check, a section keyed `name@content_hash` with its per-series
    state, written by an explicit codec per check type (`ThresholdCheck`,
    `NOfMCheck`). Not pickle: pickle ties the format to Python's class
    layout and is useless for the planned Rust rewrite;
  - pending transitions (owed notifications) and the delivered position;
  - the registry's newest timestamp per series (see Retention: the
    out-of-order guard must survive the deletion of a series' samples);
  - the current `ConfigApplied` sha, so it survives the deletion of the
    segment holding the event.
- **Recovery**:
  1. recover the catalog, rebuild series definitions from it;
  2. list segments; the newest one whose snapshot is complete is the
     starting point for checks. If the newest segment's snapshot is
     incomplete (crash during rollover), it holds no events: delete it;
  3. reconcile the catalog from every retained segment;
  4. replay every retained segment for the registry (samples within the
     window); checks restored from the snapshot skip events up to its LSN;
     a check without a matching section (new, or changed hash) warms up
     from the oldest retained segment, its decisions discarded, as
     `subscribe` does today.
- **Projections that are not checks** (builder's call) see only the
  retained window: on restart they are rebuilt from the retained segments,
  like the registry. They are derived views (ADR 0018); one that needs
  more history must be an archive plugin (ADR 0019). An optional snapshot
  codec for them can be added when one needs it; today none exists outside
  tests.
- Quarantine stays in memory (ADR 0007). A quarantined check has no
  trustworthy state, so it gets no section; after restart it warms up and,
  if the bug is deterministic and the failing record still in the window,
  is quarantined again.

### Retention

- **TTL per tenant**, in the tenant YAML; default 15 days (Prometheus').
- A closed segment is deleted when its newest sample timestamp is older than
  `wall clock - TTL` **and** nothing still needs it:
  - a later segment has a complete snapshot (always true for closed
    segments except the one right before a crashed rollover);
  - the catalog holds its definitions;
  - (later) every archive plugin and the downsampler have consumed it.
- **Pending notifications don't block deletion.** They are in the snapshot,
  so a notifier that is down for a week does not need old segments. This
  is a consequence of putting them in the snapshot, and the reason to.
- Retention runs at rollover, after the new segment's snapshot is durable.
- **RAM**: samples with timestamps older than `wall clock - TTL` are removed
  from the registry. Series definitions and each series' newest timestamp
  stay, so a late sample can't sneak in before one already seen.
- **Too-old and future samples are rejected at ingestion**: older than
  `wall clock - TTL`, or more than a configurable margin (default 10 min) in
  the future. One sample with a clock from 2030 must not be able to age out
  a whole tenant, and a sample older than the TTL would be deleted at once.
- Retention compares data time with the wall clock. Checks keep deciding in
  data time only (ADR 0005); retention is an operational policy, not a
  decision.
- **Disk limit (user's choice: option B)**: an optional `max_disk_bytes`
  per tenant, off by default. Over it, the oldest closed segments are
  deleted even if their TTL hasn't passed or something (later: a plugin)
  still needed them, and a `RetentionForced` event records which LSN range
  went and why. Like Prometheus' `retention.size` taking precedence over
  `retention.time`. Default off means the default is "never lose anything,
  raise a system alert when retention is blocked" (the alert itself comes
  with system alerts).

## Approaches considered (for building it)

- **A. Everything at once.** One format change, but a huge diff in which a
  failing recovery test can't be traced to one of five new mechanisms.
- **B. In layers, each step green (chosen).** Every step is a commit with
  its own ADR, and each mechanism is proven before the next relies on it.
- **C. Snapshots first, in the single file.** Rejected: snapshots at the
  start of a segment need segments, so this builds a temporary format to
  throw away.

## Revision: the core first, in memory, with a pluggable medium

Decided with the user while planning. The hard parts are semantics
(snapshot equivalence, identities, retention never changing a decision),
not files. So this project builds the core against a storage **medium**
port and an in-memory medium that models crashes (what was durable
survives, the rest is lost; a crash can be injected at any write). The
segment, catalog, snapshot and retention logic is written once, over the
medium. The disk medium (segment files, the catalog file, fsync, directory
syncs) is a **separate, later project**, verified by the same contract
tests. Until then the existing single-file WAL keeps backing `open_store`.

Why: tests in milliseconds, so equivalence tests can run thousands of
random histories; crash points are easier to inject in memory than with
truncated files; the interface follows what the core needs. The trap
avoided: a naive memory log never loses anything, so a bug in "durable
first, then act" would pass. The crash-modelling medium is what prevents
that.

## The steps (approach B, as first planned; see the plan for the revised order)

1. **Segments, no deletion.** The WAL becomes a directory of segments with a
   size limit. Behaviour is otherwise identical: the existing WAL, recovery
   and torn-tail tests pass unchanged (adapted only for the directory).
   ADR: segmented WAL, LSN stays global.
2. **Series catalog and reconciliation.** Tested by crashing between the
   WAL append and the catalog append. ADR: the catalog as a second source of
   truth (refines 0018, 0009).
3. **Config from YAML, content hash, `ConfigApplied`.** ADR: configuration
   from the repo, facts and state in gregoreo.
4. **Snapshots at segment start and recovery from them.** Key test:
   restoring from a snapshot yields the same check state and the same
   pending transitions as replaying the full log, for random workloads and
   rollover points. For identities whose hash is unchanged the decisions
   are identical; a config change adds exactly the closing and announcing
   transitions described above, at the `ConfigApplied` LSN. ADR: snapshots at the start of a segment.
5. **Retention.** TTL, deletion conditions, RAM eviction, too-old/future
   rejection, disk limit and `RetentionForced`. Key test: a store with
   retention makes exactly the decisions of one without it. ADR: retention
   (updates 0019).

Every crash point named in this document (between WAL and catalog, inside a
snapshot, between snapshot and deletion) gets a test that simulates it.

## Constraints

- Python 3.13, standard library only at runtime (config is JSON for now).
- Benchmarks keep working: they use a virtual clock and an in-memory event
  log, with timestamps unrelated to the wall clock. Retention is off unless a
  TTL is configured in the store's constructor, and the wall clock is
  injectable, as the store's `clock` already is.
- Ruff, line length 100; tests describe behaviour, not Python internals, so
  they can serve as the spec for the Rust rewrite (ADR 0022).

## Later (designed for, not built)

- **Downsampling**: an internal consumer of closed segments, like an archive
  plugin (ADR 0019): it writes aggregate blocks per tier (e.g. 5 min, 1 h)
  with their own TTLs, and a segment isn't deleted until it has consumed it.
  Read by dashboards only, so it runs in the background, needs no snapshots,
  and stores mergeable aggregates (min, max, sum, count). Comes with a range
  query API, or it has no reader. Its blocks become another source of truth
  once raw segments are gone and need their own ADR; ADR 0019 changes
  (gregoreo keeps dashboard history after all; plugins archive beyond it).
- **Multi-tenancy**: one directory per tenant, the tenant chosen at
  ingestion (an HTTP path or a header such as `X-Scope-OrgID`).

## Left to the builder

- Internal APIs and module boundaries (e.g. a `SegmentedLog` replacing
  `WriteAheadLog` behind the same interface, or wrapping it).
- The byte layout of snapshot sections, the catalog and the new records,
  within the existing record format and its 64 KiB cap.
- YAML schema details, as long as it names the check type and its
  parameters and leaves room for more entity kinds.
- How tests simulate crashes (fault injection in the file layer, copies of
  the directory at a point in time, ...).
