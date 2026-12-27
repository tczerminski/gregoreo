# 27. Every segment begins with a header and a snapshot; recovery starts from the newest

- Status: Accepted; refined by [0038](0038-problems-are-facts.md) and
  [0040](0040-compacted-segments.md) (head and chain kept through
  compaction); amended 2026-12-12 by [0042](0042-local-recovery.md) (a
  start reads the hot tail; the oldest replayed `PREV_HASH` is checked);
  amended 2026-12-25 by [0082](0082-delivered-names-its-notifications.md) (what is owed,
  and no delivery position);
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): no round before the roll;
  amended 2026-12-25 by [0085](0085-a-checks-definition-is-a-fact.md): a section with the
  definitions in force; amended 2026-12-26: no config in the snapshot, version 9;
  amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): the newest end,
  and what a definition replaced, version 10;
  amended 2026-12-27 by [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  no definition as the cause of a notification, version 11; amended 2026-12-28: an alert is open only
  under a definition in force, and no LSN of a closing is kept
- Date: 2026-12-10
- Refines: [0025](0025-segments-and-series-catalog.md) (what a segment
  holds, when it rolls, how recovery reads it)
- Refined by: [0028](0028-a-check-is-one-alert.md) (pending keyed and
  ordered by group; an announcement's missing value)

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
  5. Definitions the catalog lacks are appended, the partial segment of
     step 2 deleted, and the torn tails of the catalog and the active
     segment cut (`recover(cut=False)`, then `cut_tail()`), once every
     segment has passed its checks: a refused log is left exactly as
     found. Writing or rolling before every
     recovered event was read is refused (RuntimeError): only then are the
     active segment's hash and events start known. Since ADR 0038 the store
     reads the log twice and these repairs wait for `finish_recovery()`,
     called after the last point where the store can refuse.
- **Owed is the same on every path.** Three rules make a restart from a
  snapshot owe exactly what a full replay owes, and in the same order:
  - only decisions of identities applied at the snapshot's LSN stay owed
    (replay keeps nothing else; so a `subscribe`d check owes nothing across
    a restart on either path);
  - a `CheckClosing` supersedes every earlier decision of its identity:
    what it owed is dropped, not sent before the closing (revises ADR
    0026). A full replay rebuilds owed decisions of every check configured
    today, a snapshot of those configured then; dropping them on both
    paths is the one rule both can follow, and it is the "one
    closing for the whole check". A re-added identity announces afresh;
  - pending is ordered by (LSN; closings first; identity; group — series
    before ADR 0028 made a check one alert), not by
    the order checks happened to be drained, which differs between a live
    store, a replay and a restart from a snapshot. Closings first keeps a
    changed check's old identity closed before its new one fires.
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
  Amended 2026-12-28 (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)):
  `close` kept the LSN of each identity's closing, to know a decision that came late. That was for good
  too, in memory and in every snapshot. The LSN of the definition in force says the same, and the
  snapshot has it: what is decided or delivered counts if its identity is in force and its LSN is
  not below that definition's. So nothing stays of a check that ended.
- **Delivering a removed check's owed decisions before its closing** (ADR
  0026 as first written). Rejected: the snapshot holds them for checks
  configured when it was taken, a replay rebuilds them for checks
  configured today, so what went out would depend on where a segment
  rolled and on later configs. The closing covers them for receivers.
- **Pending in drain order** (stable sort by LSN alone). Rejected: drain
  order is the order checks were touched since the last drain, a span
  that differs between live, replay and snapshot restart.

## Consequences

- Startup replays checks with sections only from the newest segment;
  everything else still reads every retained segment. Retention (next)
  can delete any closed segment but the newest without losing a decision.
- A snapshot restart and a full replay are equivalent, tested as a
  Hypothesis state machine running both in lockstep over random batches,
  notifier failures, config changes (identities removed and re-added
  included), crashes at any write and restarts: same notifications, same
  check states, byte-identical logs.
- **Known limits**:
  - The chain detects mixed forks; preventing two writers of one tenant
    (a lease with an epoch) is the operator's job (ADR 0020), later.
  - Older segments' snapshots are framed and hashed but not decoded:
    recovery only ever starts from the newest.
- A pending config announcement has no value, since no sample decided
  it: `value` is `None`, written as a HAS_VALUE flag of 0 and a zero
  (ADR 0028; it was a NaN sentinel first). One encoding per decision, so
  the codec stays exact: it refuses a flag other than 0 or 1, a value
  where the flag says none, and any NaN value (a NaN sample decides
  nothing).

## Refinement (2026-12-12): the head and the chain survive compaction

ADR [0040](0040-compacted-segments.md). A compacted segment (`.col`) holds
its segment's head (`SEGMENT_HEADER`, the `SNAPSHOT` records,
`SNAPSHOT_END`) verbatim, right after its own `COL_HEADER`, so whatever
reads a segment's snapshot reads a `.col`'s the same way, without expanding
the rest. Its chain hash is the `.seg`'s, carried in `COL_HEADER`, so the
next segment's `PREV_HASH` still chains to it, and the chain check at
recovery runs over the expanded records as before. Recovery still starts
from the newest snapshot, which is always in a `.seg` (the hot tail is
never compacted).

## Amendment (2026-12-12): local recovery

ADR [0042](0042-local-recovery.md). Recovery step 3 above ("every retained
event is still replayed, oldest first: the registry needs the samples") no
longer holds. A start reads the hot tail, the newest closed segment H and
the active one A, and no older segment:

1. The catalog, as before; it supplies every definition and drop below H.
2. A newest segment without a whole snapshot is set aside, as before.
3. H and A are read whole and chained to each other. Every older segment
   is checked against the **manifest** in A's snapshot, advanced by the hot
   tail's facts (ADR 0042): its name (and so its form) and its size,
   without reading it. Missing, extra, the other form or another size is
   corruption (exit 65).
4. The replay starts at H: the catalog's definitions and drops below it,
   then H's and A's events. The registry no longer needs older samples: it
   holds the hot tail plus each series' newest sample, which the snapshot
   now carries (`Snapshot.newest_samples`, codec version 4), so H's
   snapshot seeds it. Step 4's check restores are unchanged.
5. Repairs wait for `finish_recovery`, as before. The start then delivers,
   but no longer rolls (ADR 0029's note; the "once at the end of every
   start" of "Rolling" above is gone).

**The oldest replayed `PREV_HASH` is anchored.** "The oldest retained
segment's own `PREV_HASH` isn't checked: its predecessor is gone" is no
longer true. Each snapshot's manifest lists the segments closed before it,
the last with its chain hash, so the first replayed segment's `PREV_HASH`
must equal the chain hash its own snapshot's manifest lists last
(`TenantLog._predecessor`; no hash for the log's first segment). H's in a
local start, the oldest retained segment's in a full read. A segment cut
from the front of the log no longer looks like retention either: the
manifest still lists it, and its file is gone.

The full read (every retained segment, the chain and every older snapshot
checked as above) is kept as `TenantLog(full_read=True)`: the tests'
oracle, and `gregoreo verify`'s read. "Known limits" above: older
segments' snapshots are now decoded only by the full read, which compares
each one's HA section and manifest with its replay.

## Amended 2026-12-24: the segment before an unfinished one ends where that starts

A newest segment without a whole snapshot is still set aside and deleted, but
its name says where the segment before it must end. A log where it ends
elsewhere is refused (ADR [0078](0078-a-log-that-lost-data-is-refused.md)). So
is a lone unfinished segment 0 beside a catalog generation later than 0. The
definitions appended in step 5 are the active segment's only.

## Amended 2026-12-25: what is owed, and no delivery position

The snapshot holds what is owed at its LSN and no delivered position (ADR
[0082](0082-delivered-names-its-notifications.md)). It is enough: a notification decided before
that LSN is either in it or settled, and every `Delivered` from that LSN on is replayed and
subtracted by name. The second list, of what went out but that the position did not cover, is
gone with the position.

The list is in the order of sending, each notification once, and each decided before the
snapshot. The codec refuses any other, on writing and on reading. The version is 7.

## Amended 2026-12-25: no round before the roll

`ingest` has no delivery round (ADR [0032](0032-serve-and-query-are-separate-processes.md)). The
roll comes at the end of a batch and of a drop, once the checks have decided, so the snapshot
holds what they owe.

## Amended 2026-12-26: the definitions in force are the only word on what runs

The snapshot has no `ConfigApplied`, as there is none (ADR
[0026](0026-config-from-the-repo-identity-and-config-applied.md)). Its definitions in force say which
checks are applied at its LSN. They are ascending by name, each name once, since a name has one
definition at a time (ADR
[0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). By identity, as before, two
versions of one name could stand side by side, and the codec would have had to look for it.

A section with a check's state needs its identity in force. So a check added with `subscribe` has
none: after a restart it is new, and warms up. The version is 9. Another one is refused by its
number, and the directory is left as it was.

What step 4 says of a `ConfigApplied` before the snapshot's LSN holds for a definition and a removal
there: they close and announce nothing.
