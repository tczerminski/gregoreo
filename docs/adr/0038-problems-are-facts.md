# 38. Problems are facts: in the log, in the audit, and at `/status`

- Status: Accepted; amended 2026-12-12 by [0042](0042-local-recovery.md)
  (the pre-pass reads the hot tail);
  amended 2026-12-22 by [0072](0072-ingest-has-one-thread.md): `/status`
  without `as_of_lsn`, read from the store itself;
  amended 2026-12-24 by [0080](0080-the-gateway.md): `/status` and `/health`
  through the gateway; amended 2026-12-25: through the gateway only;
  amended 2026-12-25: `DeliveryFailing` is now `DeliveryFailed`;
  amended 2026-12-25 by [0082](0082-delivered-names-its-notifications.md): when the
  delivery problem closes;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): no rounds, so an owed alert is no problem;
  amended 2026-12-25: `/status` says what is owed, and is 503 once the
  oldest has waited 60 seconds;
  amended 2026-12-25 by [0084](0084-query-judges-what-is-owed-by-its-own-watch.md):
  `query` keeps a second watch, by the same rule;
  amended 2026-12-26 by [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md):
  what closes a quarantine, and when a start writes a missing one;
  amended 2026-12-27 by [0087](0087-a-bundle-of-reported-facts-is-one-record.md): that one comes after
  the record with the check's definition; amended 2026-12-28: a start writes every missing one first
- Date: 2026-12-11
- Refines: [0007](0007-quarantine.md) (a quarantine is now written in the
  log, and replay obeys it), [0006](0006-at-least-once-delivery.md)
  (delivery still never skips; that it is stuck is now visible),
  [0027](0027-snapshot-at-the-start-of-each-segment.md) (the snapshot holds
  the open problems, and recovery repairs the medium later),
  [0031](0031-audit-log.md) (three more kinds)

## Context

When part of gregoreo stops doing its job, nobody learns of it. A log line
is the only trace:

- A check whose `apply` raises is quarantined (ADR 0007). It is blind and
  silent, and "no alerts" looks like health.
- A notification that fails stops all delivery. `deliver()` stops at the
  first failure, because the delivered position describes a prefix of LSNs
  (ADR 0006). One notification that always fails holds back every alert
  after it.
- The audit cannot explain either. An agent asking "why did no alert come?"
  gets no answer.
- Live and restarted state can differ. Replay re-derives a quarantine by
  hitting the same record, but an environmental error (out of memory) may
  not repeat. ADR 0007 accepted that cost. It is now the one we pay down.

For an alerting system, failing silently is the worst way to fail.

## Decision

**A problem is a fact in the WAL.** Replay obeys it, so a restarted store has
the same problems. `/status` and the audit are views of those facts.

### The facts

| Fact | Record type | Audit kind |
|---|---|---|
| `CheckQuarantined` | 18 | 9 |
| `DeliveryFailing` | 19 | 10 |
| `DeliveryRestored` | 20 | 11 |

Each is a record of its own, synced, never split across records.

- `CheckQuarantined` has the check's identity, `failed_lsn` (L, the record
  whose `apply` raised), the cause, the error and the wall time.
- `DeliveryFailing` names the notification that failed by its full identity
  (check, version, group, LSN) and has the error and the wall time.
  `group` is None when the failing notification is a `CheckClosing`
  closing, which has no group.
- `DeliveryRestored` has the wall time.
- **Only transitions are facts.** Failing starts, failing ends. A round that
  fails while delivery is already failing writes nothing; every failed
  attempt still goes to the log line. This is what stops a flood.
- A quarantine is closed by the `ConfigApplied` that no longer lists its
  identity. That fact exists already, and the same step's `CheckClosing`
  closes the frozen alerts, now honestly, because the check is gone.
  A quarantined check's open alerts stay open and frozen until then: closing
  them would tell the on-call that something resolved when nothing did.
- Wall time is evidence, shown in views. Nothing in the store decides by it.

**The cause travels in the payload.** It is the sample being applied (its
series' labels, timestamp, value and LSN). The audit's live and catch-up
paths then build the same bytes from the fact alone (ADR 0031), and never
read L back from a log that retention may have deleted. The fact refuses
`cause.lsn != failed_lsn`, in the constructor and in both decoders: the
cause is the sample at L, so anything else was never written by us.

**Error values.** An error is stored as a value, never as an exception
object: `ErrorValue(type, message)`. Making one never raises, whatever the
exception does, because it runs on the failure path of a failure.

- The type name is cut to 128 characters, the message to 512. Both are
  escaped with `backslashreplace` first, then cut, so a lone surrogate
  becomes text and the cut never splits an escape.
- A guarded read gives `<unnamed>` when `__name__` raises or is no `str`,
  and `<unprintable T>` when `str(error)` raises or is no `str`. A `str`
  subclass whose `encode` raises is handled by calling `str.encode`
  unbound.
- The decoders refuse a longer type or message: bytes we never write.
- Options for the message: `repr` (can raise too), `errors="replace"` (loses
  the byte), `backslashreplace` (chosen). The traceback still goes to the log
  line.

### Live mode

Whether the store is live or replaying is an explicit mode, and **replay
never appends**.

- Every `Check` that is quarantined while the store is live gets a fact,
  written right away, as soon as the check is out of dispatch. The invariant
  is that after L the check sees nothing. Other records may lie between L
  and the fact, and that is harmless: the check was drained by the salvage
  rule at the moment of quarantine.
- A warm-up quarantine of an identity being applied gets a fact too: it is
  configured but blind from the start.
- A projection that is not a `Check` gets none. It has no identity, so its
  problem could never close.
- Delivery is a two-state machine. A round that ends with a failure while no
  delivery problem is open writes `DeliveryFailing` after the round's
  `Delivered`. A round that ends without a failure while one is open writes
  `DeliveryRestored`, also a round with nothing pending: after a restart,
  owed decisions may have been superseded by a later `CheckClosing`, so
  pending can empty without anything being sent. The problem must still
  close.
- **A fact reaches `Problems` at once, the other projections in LSN
  order.** A fact is written in the middle of a dispatch (a check raised on
  L, and later projections in L's route and the rest of L's record have yet
  to see theirs) or of a round, with an LSN past all of that. `Problems`
  applies it at its append, since delivery's two-state machine reads it
  within the same round. For the plain projections it is queued and handed
  out before any entry of a higher LSN, and at the end of the write, so they
  see the log in LSN order, live as on replay. Options: dispatching it at
  once (a plain projection saw it before entries of lower LSN, unlike on
  replay), queuing `Problems` too (a round would read a state its own write
  had already changed), or this. The handout cannot recurse: a fact never
  goes to a check, and a plain projection raising on it is quarantined
  without a fact.
- Facts are audited with their batch or round, sorted by LSN with the
  decisions. Auditing a fact on its own would move `audited_to` past
  decisions not yet audited, and a crash would lose them for good.
- A failed append of a fact fails the store, as any other log write.

### Recovery

**A pre-pass reads the facts first.** Before replay it collects every
`CheckQuarantined` in force from the snapshot and the retained records.
"In force" means no later `ConfigApplied` leaves the identity out. Replay
then **quarantines each check at L itself**, before dispatching L, so the
check never applies L or anything after it. Without the pre-pass, an
environmental error that does not repeat would let the check run past L on
replay, through a drain perhaps, and those decisions would have to be
undone.

- **The log is read twice.** The first read is the pre-pass, the second is
  replay. This costs a second pass over the retained log at every start.
  Correctness comes first (ADR 0022); a pre-pass that is cheaper is a
  Rust-rewrite question.
- **The earliest `failed_lsn` in force wins.** If a check raises earlier on
  replay than live (L' < L, a bad environment this time), it is quarantined
  at L'. Recovery then writes a fact of its own for L' (the condition is "no
  fact in force at this L"), and the pre-pass keeps, per identity, the
  fact with the smallest `failed_lsn`.
- **A missing fact is appended after replay.** If replay quarantined a
  configured check with no fact in force, recovery appends the fact at the
  first moment the store may write: after replay, `finish_recovery`, the
  checks' settle, the audit's catch-up and a `RetentionForced`'s deletes,
  and before this start's `HaConfigApplied` and `ConfigApplied` and the
  first delivery round, as it already appends a `ConfigApplied`. That
  covers a crash between L and the fact, and a check that raises during
  warm-up in replay (a new identity in today's config). Otherwise a
  deterministic bug plus a crash in that window would be silent again.
- **An environmental error plus a crash before the fact leaves nothing.** No
  fact, no quarantine: something that was never durable did not happen.
- **A fact for an unconfigured identity is a no-op.** The pre-pass ignores
  it, and so do `Problems` on replay and the snapshot restore. This start's
  `ConfigApplied`, written with the same set, closes it in the log. Options:
  the no-op alone (the log would still say "open", and an identity
  configured at a later start would be quarantined by an old fact), or a
  closing fact of its own (a fourth fact for what `ConfigApplied` already
  says). The chosen one mirrors the orphan-alert closing of ADR 0026 and 0028.
- **A fact whose `failed_lsn` is not below its own LSN is refused**, in the
  decoder the record reader and the snapshot codec share. The application
  layer cannot raise `WalCorrupted`, and the refusal must come before any
  repair.
- **Delivery state comes from `Problems`**: if the last delivery fact is
  `DeliveryFailing`, the problem is open after a restart, and the first round
  restores it or keeps it open. A `DeliveryFailing` replaces no file: the WAL
  is still the one source of truth (ADR 0018).

### Repairs are deferred: `finish_recovery`

Reading the log twice broke "a refused log is left exactly as found" (ADR
0027, 0030). The first read's end made the repairs (cut the torn tails,
complete the catalog, delete stale generations and a snapshot-less newest
segment). The store's own refusals, which need the registry replayed up to
the snapshot, came only in the second read, after the log had been
changed. An older hole existed too: when no events followed the snapshot,
the same refusals came after the repairs.

The repairs now wait for `EventLog.finish_recovery()`, which the store calls
only after the last point where it can refuse.

- Options: (a) refuse everything in the first pass (impossible, the checks
  need the registry replayed); (b) a second, non-mutating scan (duplicates
  the checks and risks them drifting apart); (c) deferred repairs (chosen).
- `RecordFile.read` reads up to the torn tail while a cut is pending;
  `append` still refuses. (`WalEventLog` is removed by
  [0039](0039-the-disk-medium.md); `TenantLog` is the only log.)
  `WalEventLog` recovers with `cut=False` and cuts
  in `finish_recovery`. `TenantLog` keeps what it would repair and makes
  the repairs there. `TenantLog` raises `RuntimeError` for a write before
  that.
- `WalEventLog` accepts an append before `finish_recovery` when there is no
  torn tail. The store never does that; see Consequences.

### Snapshot version 3

The snapshot holds `Problems`, so a problem survives retention deleting the
segment of its fact.

- `Problems` keeps, per problem, the opening fact (id, `since`), plus for a
  quarantine the earliest-failed fact in force. The first says what `/status`
  calls `id` and `since`. The second is the record the check actually stops
  at, so it gives `error` and `cause`. The snapshot stores them as the facts
  themselves, in their record layout: one encoding per fact.
- The codec accepts a second quarantine fact for one identity only if it
  fails strictly earlier than the first. Every other duplicate, a third fact,
  unsorted or repeated LSNs, a fact at or after the snapshot's LSN, or a
  failed LSN not below its fact's LSN is refused.
- **Older snapshots are refused** (version 2): nothing is deployed, so no
  legacy compatibility.
- `_restore` re-quarantines the snapshot's quarantined identities and throws
  away what their warm-up decided. It also drops a quarantined check's
  pending decisions from its quarantine LSN on, so a restart from a snapshot
  owes what a full replay owes.

### `GET /status`

Served next to `/health`. `/health` says the process is up; `/status` says
gregoreo is doing its job. It answers 200 with `"status": "ok"` when no
problem is open, and 503 with `"degraded"` when at least one is. The body is
JSON: `durable_lsn`, `as_of_lsn` and the problems sorted by `since`, each
with `id`, `kind`, `subject`, `since`, `cause`, `error`, `impact` and
`remedy`. `impact` and `remedy` are computed by the view, never stored. The
`remedy` lists the actions that would fix the problem, each a name from a
fixed vocabulary with its parameters, and `"available": false` until it
can be run, so a client (a person, later an agent) never has to guess.
Sorting by `since` puts first the problem that is usually the cause of
those after it. Like the rest of the admin API, `/status` is gregoreo's
own, not a Prometheus-compatible endpoint.

- **How it reads the state** (superseded 2026-12-22 by
  [0072](0072-ingest-has-one-thread.md): the handler asks the store between two
  writes). Only the writer thread touches the store.
  After the start and after every batch (every delivery round runs inside
  one), the writer publishes an immutable `StatusView` by swapping one
  reference. The handler reads it: no lock, no request in the writer's
  queue. Options: (a) asking through the writer's queue (answers 503 exactly
  when the queue is full, and waits behind a slow `notify()`); (b) a lock
  shared with the writer (breaks the single-writer invariant); (c) the
  published view (chosen). It costs staleness: the view may be one batch old.
- **`durable_lsn` is not `as_of_lsn`** (superseded 2026-12-22 by
  [0072](0072-ingest-has-one-thread.md): `as_of_lsn` is gone). The store fires an `on_durable` hook
  once a batch is synced and applied, before the audit and the delivery
  round. The writer publishes that number as `durable_lsn` on its own. So
  `durable_lsn > as_of_lsn` means a batch is durable but its round has not
  ended: the writer is stuck in `notify()`. Options: (a) keep the two equal
  (the staleness shows in neither number); (b) a wall-time `as_of` (needs a
  clock and a threshold, and an idle store would look stuck); (c) two LSNs
  (chosen). No read is torn: an int attribute is rebound atomically in
  CPython, and the handler reads the view first, then `durable_lsn`, while
  the writer sets them the other way round.
- **Details that a client sees.** NaN and the infinities are rendered as
  the strings `"NaN"`, `"+Inf"` and `"-Inf"` (Prometheus' spelling): JSON has
  no such number, and `null` would mix "no value" with NaN. `cause` is always
  present, `null` when absent, so a problem has one shape. HEAD and a query
  string (`/status?x=1`) are accepted. The response carries
  `Cache-Control: no-store`, since a cache between a monitor and gregoreo
  would show a state that no longer is.
- A process that is down does not answer, and the monitor sees that as well.
- **An idle store stays degraded until its next write.** Delivery rounds run
  only within a write (a batch, a drop) and at start, so after the notifier
  recovers, a store nobody writes to keeps its `DeliveryFailing` open and
  answers 503 until the next batch runs a round that ends without a failure.
  A known behaviour, not fixed here: a store fed by scrapes or remote write
  is never idle for long. An idle delivery tick (the writer running a bare
  round when its queue has been empty for a while) is the later option; it
  would need a timer in the writer, which today only reacts to requests.

### The audit

Each fact has its own kind (9, 10, 11), built from the fact alone at its LSN.
The query process and the later MCP read problems from there.

## Options considered

- **A, chosen: problems are facts in the WAL; replay obeys them.**
- **B, rejected: problems derived on replay, nothing in the WAL.** Less code.
  But the environmental gap stays, delivery failures (which come from the
  outside world) cannot be replayed at all, and the query process would have
  nothing to read.
- **An entry in the failing record, rejected.** A projection sees a record
  only after it is durable, so nothing can be added to it.
- **System alerts through the notifier, rejected.** A broken notifier cannot
  report itself, and `/status` is the channel chosen, for a monitor
  outside gregoreo.
- **A dead letter (skip a notification that always fails), rejected.** It
  would change delivery from "never skips" to "may skip", a decision of its
  own. Here the blockage is made visible, not removed.
- **One `PROBLEM` record with a kind byte, rejected** for three records: one
  layout per record, as the other facts are, and each decoder refuses its own
  bytes.
- The options for the `/status` read, for `durable_lsn`, for the error text,
  for an unconfigured identity and for the repairs are given where they are
  decided, above.

## Consequences

- A restart has the same problems the run had, also past retention, because
  the snapshot holds them.
- The pre-pass reads the log twice at every start. It is the price of
  quarantining at L without an undo.
- `/status` may be one batch stale, and says how stale: `as_of_lsn` stops
  moving while the writer is stuck in `notify()`, and `durable_lsn` runs ahead.
- New recovery refusals, each tested with the medium compared before and
  after: a quarantine not after its `failed_lsn` (in the log and in a
  snapshot), a version-2 snapshot, and the new snapshot section's checks.
- **Known residues**, not fixed:
  - *Open alerts in [L', S).* On a segmented log the snapshot at S holds
    what a check decided between L' and S while it still ran live. A full
    replay that quarantines at L' never records those decisions, and open
    alerts cannot be rolled back from a snapshot. So a segmented log and a
    single WAL can disagree about an alert still open at S (what is
    `announced`, which orphans are closed). It needs an
    environment-dependent L' below the snapshot S, which is ADR 0007's
    accepted environmental cost. Pending is filtered; open alerts are not.
  - *A theoretical gap in the pending filter.* `_restore` drops a
    quarantined check's pending from its quarantine LSN on. It could miss
    only on a hand-built log whose newest snapshot predates an earlier
    second fact (F2) after retention. The store's own rolls cannot produce
    one, so no code guards it.
  - *`WalEventLog` before `finish_recovery`* (gone with the class, ADR
    0039). With no torn tail it accepts
    appends before `finish_recovery`. The store never does, and `TenantLog`
    refuses.
- **Later, not built:** re-arming a quarantined check, a dead letter, system
  alerts, the no-data problem (one more kind) and MCP actions that fix a
  problem. Every such action will be a fact in the WAL with who acted, and
  will go through `ingest`, the only writer. The problem model is ready for
  them: `remedy.actions` names the operation, `"available": false`.

## Amendment (2026-12-12): local recovery

ADR [0042](0042-local-recovery.md). A start now reads only the hot tail
(the newest closed segment and the active one), and so does the pre-pass:
it collects the `CheckQuarantined` facts in force from the newest
snapshot's `problems` and the hot tail's records. A fact older than the
hot tail lives on in the snapshot's `problems`, exactly as one past
retention already did ("Consequences": "a restart has the same problems
the run had, also past retention"). "The log is read twice" still holds,
for the hot tail: the pre-pass through `recover`'s own read, then the
replay through `replay`. Its cost no longer grows with the TTL.

"A refused start leaves the medium exactly as found" is kept, and is now
also why retention deletes a segment the start never read without reading
it: a strict read there could refuse after this start's repairs (ADR 0042,
"Retention deletes an unread segment unread").

## Amendment (2026-12-22): `/status` reads the store

`ingest` has one thread (ADR [0072](0072-ingest-has-one-thread.md)), so a request for
`/status` is answered between two writes, from the store itself.

- The view is never a batch old, so `as_of_lsn` has nothing to say and is no
  longer in the body. The keys are `status`, `durable_lsn` and `problems`.
- The published view, the swapped reference and the `on_durable` hook are
  gone.
- A `notify()` that hangs now shows as a `/status` that does not answer, not
  as two LSNs that differ.

An idle store still stays degraded until its next write. The loop turns
without traffic now, so an idle delivery round needs no timer; it is not
built.

## Amendment (2026-12-24): `/status` and `/health` through the gateway

The gateway (ADR [0080](0080-the-gateway.md)) answers both as well, from what `ingest` tells
it through the port at the moment of the question. `ingest`'s own endpoints are unchanged
until its HTTP goes.

- The rows of `/status` are the same, with the same keys in the same order. The body has no
  `durable_lsn`, which the port does not tell.
- **A third state, `"unknown"`,** with 503, a `reason` and no problems: `ingest` did not
  answer. Before, a process that was down gave no answer at all.
- A problem of a kind the gateway does not know counts as one: "degraded".
- **`/health` is about writing, not about the process.** It is 200 when `ingest` acknowledged
  a frame of no facts, also with a problem open, and 503 when it did not.

## Amendment (2026-12-25): `/status` is the gateway's alone

`ingest` has no HTTP any more, so the gateway's `/status` and `/health` are the only ones.
`durable_lsn` is gone from the body and from the store: nothing told it any more. `query`'s
answers carry the LSN of the newest audited fact it has read.

## Amendment (2026-12-25): `DeliveryFailing` is `DeliveryFailed`

A fact's name says what happened, in the past tense (ADR [0048](0048-domain-driven-design.md)).
`DeliveryFailing` was the one domain event that named a state instead. The state it opens has
its own name, the delivery problem. The text above keeps the old name.

| Was | Is |
|---|---|
| `DeliveryFailing` | `DeliveryFailed` |
| `DELIVERY_FAILING`, WAL record 19 and audit kind 10 | `DELIVERY_FAILED`, the same numbers |
| the kind `delivery_failing` in `/status`, `query`'s answers and `explain` | `delivery_failed` |
| "delivery failing" on the page | "delivery failed" |

No stored byte changes, so no format has a new version. A reader of the answers does see
another `kind`: a monitor that looks for `delivery_failing` in `/status` has to look for
`delivery_failed`.

## Amendment (2026-12-25): when the delivery problem closes

A delivery is reported to the store by name (ADR
[0082](0082-delivered-names-its-notifications.md)), and the two facts follow from the reports,
not from how a round ended:

- `DeliveryFailed` is written for the first failed notification that is owed, while no delivery
  problem is open. A report of one that is not owed opens nothing.
- `DeliveryRestored` is written after any accepted `Delivered` while the problem is open, also of
  another notification than the one that failed. That one may be superseded, and then no
  delivery of it ever comes.
- At a start that owes nothing while the problem is open, `DeliveryRestored` is written too. This
  is the case the text above calls "a round with nothing pending". It happens only at a start,
  as only there something owed can go without being delivered.

So a round that sends some and then fails, in an outage, writes both: restored, then failed.

`/status` says "owed" where it said "pending": `1 notification owed, oldest from LSN …`.

## Amended 2026-12-25: no rounds

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)). Two things
said above of its delivery rounds change:

- A delivery problem opens only by a reported failure. An alert that is owed and that nobody
  tried to send is no problem, and `/status` answers 200 (for 60 seconds, by the next section).
- "An idle store stays degraded until its next write" no longer holds: an accepted report closes
  the problem, with samples coming in or not.

## Amended 2026-12-25: `/status` says what is owed, and for how long

A delivery problem opens only by a report. A `deliver` that is down, or was never started,
reports nothing, so `/status` was 200 while alerts went to nobody, for ever. That is the one
failure an alerting system must not keep to itself.

Decided: every known answer has `owed`, and the gateway answers 503 `"degraded"` once the
oldest notification owed has been the same one for 60 seconds. `problems` may then be empty.

```json
{
  "status": "degraded",
  "problems": [],
  "owed": {
    "count": 3,
    "oldest_lsn": 1234,
    "waited_seconds": 75
  }
}
```

With nothing owed it is `"owed": {"count": 0}`. An `"unknown"` answer has no `owed`.

**This is the avowed exception to "problems are facts".** No fact opened it, so it is no row of
`problems`, has no id and is not in the audit. Options:

- **A fact `ingest` writes after 60 seconds.** It would be in the log and in the audit. But it
  is about the passing of time and not about anything that happened: `ingest` would need a
  timer, and its clock would decide a fact, which no replay could decide again (ADR
  [0005](0005-data-time-in-checks.md) keeps clocks out of decisions).
- **A row of `problems` made up by the gateway.** One list for a client to read, but a row
  whose `id` and `since` name no fact, among rows whose do.
- **`owed` beside `problems` (chosen).** Cost: a monitor that reads only `problems` sees a 503
  with an empty list. The status code and `status` still say it.

**When the wait starts again:** only when the oldest is another one.

- *Also when the count goes down.* Rejected: that says that something was delivered, not that
  the oldest was. With one notification that never goes out (LSN 267) and another decided and
  delivered every 20 seconds, `/status` was still 200 with `waited_seconds` 0 after 80 seconds.
  The one alert nobody hears of would be hidden by those that work.
- *Only when the oldest changes (chosen).* Cost: a passing 503 while one LSN has more
  notifications than go out in 60 seconds, for example when a TTL drops thousands of hosts with
  an alert each. It ends by itself, when the last of them is out.

**What to do about it:** if `deliver` is not running, start it. If it is and `oldest_lsn` stays the
same, that notification cannot go out. Removing or changing its check, with a restart of `ingest`,
supersedes it (ADR [0082](0082-delivered-names-its-notifications.md)).

**Whose the wait is:** the gateway's (`OwedWatch`), told at every acknowledgement and measured on
a monotonic clock. It outlives a stream, as a restart of `ingest` delivers nothing, and starts at 0
with the gateway. A file for it would be state to keep for one minute's gain.

**Why 60 seconds:** `deliver` looks for something to send every 200 ms, and sends the oldest
first, so an oldest that stays for a minute is no busy moment. Shorter would call a restart of `deliver` a failure. A receiver
that needs a minute for the notifications of one LSN would change it.

`/health` does not look at it: samples can be written, and a restart of the gateway
delivers nothing.

## Amended 2026-12-25: whose the wait is

Two watches, one rule. The gateway's is as said above. `query` keeps its own (`BoardWatch`), so that
its status page says "delivery overdue" where it said "no open problems" beside a 503. Processes do
not ask each other (ADR [0032](0032-serve-and-query-are-separate-processes.md)), so the rule
(`OwedWatch`) is among the facts, and each process has the wait it saw itself. When the watch of
`query` is told, and why the two can differ: ADR
[0084](0084-query-judges-what-is-owed-by-its-own-watch.md). What the status page shows: ADR
[0045](0045-query-process-and-explain.md), "What the status page says of what is owed".

The exception stays one: overdue is no row of `problems`, on the page's side either (`/api/shard`).

## Amended 2026-12-26: what closes a quarantine

There is no `ConfigApplied` (ADR
[0026](0026-config-from-the-repo-identity-and-config-applied.md)). Where the text above names it:

- **A quarantine is closed by the fact that ends its identity:** the `CheckRemoved` of the check, or
  a `CheckDefined` that gives its name another version. The `CheckClosing` at that LSN closes the
  alerts. "In force" means that no later fact of these two ended the identity.
- **A quarantine of an identity that is not configured** is still a no-op at the replay. The same
  start then writes the fact that ends the identity.
- **A missing `CheckQuarantined` is written after the start's removals and definitions,** not before
  them. But that of a check which is new in this config, or whose definition the audit lacks, is
  written right after that definition and audited with it (ADR
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md), "A quarantine comes right
  after the definition it is about"). Since 2026-12-27 a record holds many definitions, and their
  quarantines follow the record (ADR [0087](0087-a-bundle-of-reported-facts-is-one-record.md)).

## Amended 2026-12-28: a start writes every missing quarantine first

A start writes no definition and no removal any more (ADR
[0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)), so its first
write is every missing `CheckQuarantined`, before the audit's catch-up. No cut then leaves a
definition audited with nobody told that its check is out. They were written in two stages, those of
checks whose definition the audit lacked before the catch-up and the others after it, as one that
fitted no record would have kept the audit from what other checks had decided. The labels of a series
are bounded now, so each fits (ADR
[0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md)).
