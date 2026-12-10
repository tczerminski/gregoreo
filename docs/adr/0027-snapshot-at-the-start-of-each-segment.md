# 27. Every segment begins with a header and a snapshot; recovery starts from the newest

- Status: Accepted
- Date: 2026-12-10
- Refines: [0025](0025-segments-and-series-catalog.md) (what a segment
  holds, when it rolls, how recovery reads it)

## Context

Retention (ADR 0019) will delete old segments (ADR 0025). Checks,
delivery and the out-of-order guard are rebuilt by replaying the log, so
once a segment is gone what it decided is gone with it: a check's
debounce clock, a FIRING owed to a notifier that is down, the newest time
of a series whose samples were all in it. Something must carry that state
past the deletion, and recovery must be able to start from it. And once
files come and go, recovery must also be able to tell that the files it
finds belong together.

## Decision

- **A segment's frame**: `SEGMENT_HEADER`, then the state at the segment's
  start as `SNAPSHOT` records closed by an empty `SNAPSHOT_END`, then
  events. Record types 6 to 9 are `SNAPSHOT`, `SNAPSHOT_END`,
  `SEGMENT_HEADER` and `CATALOG_HEADER`. A segment takes events only once
  its `SNAPSHOT_END` is durable. The log's first segment begins with the
  empty snapshot, so every segment has the same frame.
- **Segment header**: `LOG_ID (16 bytes) | START_LSN u64 | PREV_HASH (32
  bytes)`. The catalog's first record is `CATALOG_HEADER(LOG_ID)`.
  - `LOG_ID` is random (`os.urandom`), made with the log, in every segment
    and the catalog; a file with another one is corruption ("belongs to
    another log"). It catches a foreign or re-created log.
  - `PREV_HASH` is SHA-256 of the previous segment's records, each hashed as
    `LSN u64 | TYPE u8 | LENGTH u32 | payload`, in order (32 zero bytes for
    the first segment). Over records, not file bytes, so it means the same
    on any medium. Recovery checks every closed segment against its
    successor's header while it reads the segments for replay, no pass of
    its own. The oldest retained segment's own `PREV_HASH` isn't checked:
    its predecessor is gone. The active segment isn't chained yet. It
    catches segments glued together from two forks of one log, and a
    replaced segment.
- **The snapshot** (codec: ADR 0026's section on snapshots,
  `infrastructure/snapshot_codec.py`): LSN, delivered position, the last
  `ConfigApplied`, per check identity the check type's own encoding of its
  series' states, the newest time per series, the open-alerts state, and
  every notification a restart owes: pending ones, and those that went out
  but that the delivered position doesn't cover yet (another of the same
  LSN failed), since a replay of the whole log owes those again too.
- **Rolling**: the store calls `roll(snapshot)` once per batch, after the
  batch's delivery round, and once at the end of every start; if the
  active segment's events reached the limit, a segment starting at LSN L
  is written with `snapshot(L)`. The limit counts events only, so a
  snapshot larger than it doesn't make every batch roll.
- **Recovery**:
  1. The catalog (created with a new `LOG_ID` for a new log; segments
     without a catalog, or without its header, are corruption).
  2. A newest segment without `SNAPSHOT_END` (a crash during a roll; empty,
     or a header and part of a snapshot) holds no events and is deleted,
     after checking that the segment before it has a whole snapshot (and
     that its header, if any, is this log's). If it was the only segment,
     it must be the log's first with nothing cataloged; the log is then
     started again.
  3. The newest segment's snapshot is the starting point. Every retained
     event is still replayed, oldest first: the registry needs the samples,
     and so do projections that aren't checks and checks the snapshot has
     no section for (new identities, quarantined checks, check types
     without a codec), which warm up as on any start.
  4. A check that has a section sits out until replay reaches the
     snapshot's LSN, is restored there, and receives only what follows.
     Pending, delivered position, open alerts, newest times and the applied
     config come from the snapshot and are advanced by the events after
     it. Before the snapshot's LSN nothing is decided: warm-up decisions
     are dropped and a `ConfigApplied` there closes and announces nothing,
     because the snapshot already holds what those decided.
  5. Definitions the catalog lacks are appended once every segment has
     passed its checks, so a refused log is left exactly as found (only
     the dropped partial segment of step 2 precedes those checks).
- **The out-of-order guard keeps its own newest time per series** in the
  registry, apart from the samples, and the snapshot carries it: a late
  sample is refused after a restart even if every sample of its series
  is gone.
- **A section that isn't what its check type writes** is `MalformedState`
  (domain); the composition root (`open_memory_store`) reports it as
  `WalCorrupted`, since the application layer doesn't know the log's errors.

## Options

- **Snapshot at the end of a segment.** Rejected: the snapshot that lets
  segment N be deleted is the state after N; written at N's end it is
  deleted with N. At the start of N+1 it lives in the file that stays, and
  every segment is self-contained: its starting state, then what happened.
- **Snapshot files next to the log** (write a temp file, rename). Rejected:
  a second kind of durable file with its own atomicity rule and its own
  corruption story. In the log, a snapshot is records like any other: CRC,
  torn-tail rule, LSN order. The cost: a snapshot spans many records (64
  KiB each), hence `SNAPSHOT_END` and the codec's length and checksum.
- **One snapshot for the whole store, not per identity.** Rejected: a
  section per check identity (name and content hash, ADR 0026) means a
  config change that doesn't touch a check keeps its state; a changed or
  new check simply has no section and warms up.
- **Pending notifications outside the snapshot** (keep segments until they
  are delivered). Rejected: a notifier down for a week would then keep a
  week of segments. In the snapshot, delivery never blocks retention.
- **The tenant's name as the log id.** Rejected: a tenant re-created under
  the same name, or a backup restored next to the live copy, shares the
  name but not the history. A random id is what Postgres' system
  identifier and SQLite's WAL salt do.
- **No hash chain** (log id and LSN continuity only). Rejected: two forks
  of one log (a restored copy that kept running next to the original)
  share the id and line up by LSN, so their segments could be mixed
  undetected. A chain of hashes, like git's parent hashes, detects it.
- **Rereading a segment at the roll to hash it.** Rejected for a running
  hash kept as records are written: the same bytes, no 64 MiB reread per
  roll. Recovery hashes while it replays.
- **Snapshotting before the delivery round.** Rejected: the round's facts
  would land after the snapshot and its owed notifications would sit in a
  snapshot moments before they are delivered.
- **Keeping open-alert entries a closing covers.** Rejected (this ADR
  changes `OpenAlerts`): an entry at or below its identity's closing reads
  as OK whatever it says, so `close` drops such entries and none is added.
  Keeping them cost memory forever per removed identity and made the state
  depend on history (a store restarted from a snapshot held decisions of a
  check removed at that restart that a replay never makes), so two stores
  that behave the same snapshotted different bytes.
- **Delivering a removed check's owed decisions after a snapshot restart.**
  The snapshot knows them, but a replay of the whole log doesn't make
  them (the check isn't configured). Rejected: what is delivered must not
  depend on where a segment rolled. They are dropped at restore; the
  check's `CheckRemoved` closes them for receivers (ADR 0026).

## Consequences

- Startup replays checks with sections only from the newest segment;
  everything else still reads every retained segment. Retention (next)
  can delete any closed segment but the newest without losing a decision.
- A snapshot restart and a full replay are equivalent, tested as a
  Hypothesis state machine running both in lockstep over random batches,
  notifier failures, config changes, crashes at any write and restarts:
  same notifications, byte-identical logs.
- **Known limits**:
  - The chain detects mixed forks; preventing two writers of one tenant
    (a lease with an epoch) is the operator's job (ADR 0020), later.
  - A check removed at one restart and re-added at a later one: a full
    replay rebuilds the decisions it owed when it was removed (replay
    follows today's config, the same dependence ADR 0026 notes for
    announcements); a snapshot restart dropped them at the removal, when
    its `CheckRemoved` went out. The equivalence holds for every config
    sequence that doesn't bring back a removed identity.
  - A check added at runtime with `subscribe` is outside the config: its
    owed decisions are in a snapshot (and delivered after a restart if it
    is configured then), where a full replay discards them as warm-up.
  - Older segments' snapshots are framed and hashed but not decoded:
    recovery only ever starts from the newest.
- A pending config announcement carries NaN as its value; the snapshot
  codec now writes any NaN as the canonical one and accepts only that,
  where it refused NaN before (it is still exact).
