# Problems are facts: in the log, in the audit, and at `/status`

Status: approved by the user, 2026-12-11. The plan is written after remote write is merged. Built on its own branch, after remote write is
merged. Re-arming a quarantined check is a later, separate piece.

## Why

When part of gregoreo stops doing its job, nobody learns of it. A log line
is the only trace:

- **A check whose `apply` raises is quarantined** (ADR 0007). It is blind
  and silent: no alerts looks like health.
- **A notification that fails to send stops all delivery.** `deliver()`
  stops at the first failure and retries in the next round, because the
  delivered position describes a prefix of LSNs (ADR 0006). One notification
  that always fails, or a receiver that is down, holds back every alert
  after it.
- **The audit can't explain either one.** An agent asking "why did no alert
  come?" gets no answer. The audit is meant to hold every domain event, and
  the planned MCP server reads it.
- **Live and restarted states can differ.** Replay re-derives a quarantine
  by hitting the same record. An environmental error (out of memory) may not
  repeat (the cost ADR 0007 accepted).

For an alerting system, failing silently is the worst way to fail.

## Goals

1. **A problem is a fact in the WAL.** Replay obeys it, so a restarted store
   has the same problems.
2. **It is an audit entry,** so the query process (and later MCP) sees it.
3. **`GET /status` lists the open problems.** The HTTP code is the verdict:
   200 when there are none, 503 when there is at least one. The body says
   what, since when, why, what it breaks and what to do. Something outside
   gregoreo monitors it (the user's assumption): Prometheus, an uptime
   checker, a probe. A process that is down doesn't answer, and the monitor
   sees that as well.

Two problem kinds in this design:

- **`check_quarantined`**
- **`delivery_failing`**: the notifier raised, and delivery is stuck behind
  the notification that failed.

## Non-goals

- **System alerts through the notifier.** `/status` is the channel (the
  user's call). A notifier that is broken couldn't report itself anyway.
- **Skipping a notification that always fails** (a dead letter). It would
  change delivery from "never skips" to "may skip", which is a decision of
  its own. Here the blockage is made visible, not removed.
- **Re-arming a quarantined check.**
- **MCP itself, and actions that fix problems.** Both come later. The
  user requires that MCP will eventually **fix** problems as well as read
  them, e.g. re-arm a quarantined check. Every such action will be a fact
  in the WAL, recording who acted (agent, on whose behalf), and will go
  through `serve`, the only writer. Reads stay in the query process.
  Permissions come with that project. This design makes the problem model
  ready for it, and builds no action.
- **The no-data problem.** It will be one more kind later.

## Anti-goals

- **A false "resolved".** A quarantined check's open alerts stay open,
  frozen (the user's decision): closing them would tell the on-call that
  something resolved when nothing did. Its `/status` entry says they are
  frozen.
- **Replay that writes.** The replay loop never appends.
- **State that depends on the clock.** Wall time is recorded as evidence
  and shown in views. Nothing in the store decides by it.
- **A flood.** Only transitions are facts: failing starts, failing ends.
  Every failed attempt goes to the log line, not to the WAL.

## Approaches

- **A, chosen: problems are facts in the WAL; replay obeys them.** `/status`
  and the audit are views of those facts.
- **B, rejected: problems derived on replay, nothing in the WAL.** Less
  code. But the environmental gap stays, delivery failures (which come from
  the outside world) can't be replayed at all, and the query process would
  have nothing to read.
- **Rejected without a vote: an entry in the failing record.** A projection
  sees a record only after it is durable, so nothing can be added to it.

## Design

Calls marked *(my call)* were settled without the user and are listed for
review.

### The problem model (one model, three views)

Every open problem has these fields:

- **`id`:** stable, the LSN of the fact that opened it.
- **`kind`:** from a fixed vocabulary: `check_quarantined` or
  `delivery_failing`.
- **`subject`:** what it is about: the check's identity, name and content
  hash, or `notifier`.
- **`since`:** the opening fact's LSN and its wall time, recorded as
  evidence.
- **`error`:** type and message, bounded.
- **`cause`:** for a quarantine, the sample being applied (series labels,
  timestamp, value) and the LSN L of its record. It is absent when the
  failing entry was not a sample.
- **`impact`:** computed by the view, never stored.
- **`remedy`:** computed by the view, never stored, and structured. It has
  a text for a person, plus `actions`: the operations that would fix the
  problem, each a name from a fixed vocabulary and its parameters, e.g.
  `{"action": "rearm_check", "check": "high_latency@3f9a1c"}`. In this
  design no action can be executed yet; the list says what a person (and
  later an agent, through MCP) would do. An action with no implementation is
  listed with `"available": false`, so a client never has to guess.

`impact` for a quarantine is "the check is blind; N open alerts frozen".
For delivery it is "N notifications pending, oldest from LSN x". `/status`
computes them live in `serve`. The query process can only give what the
facts say, and says so.

### The facts

All the facts are records of their own, synced. Their codes (record types
and audit kinds) are chosen after the rebase onto merged remote write, after
the HA codes.

**`CheckQuarantined`** carries:

- the identity;
- `at`, the LSN L whose `apply` raised;
- the cause, which travels in the payload *(my call)*, so the audit's live
  and catch-up paths build the same bytes from the fact alone (ADR 0031)
  and never have to read L back from a log that retention may have deleted;
- the error;
- the wall time.

**`DeliveryFailing`** is written at the first failed round after a
successful one, or after the start. It carries:

- the error;
- the LSN of the notification that failed;
- the wall time.

**`DeliveryRestored`** is written at the first round that delivers anything
after a `DeliveryFailing`.

Facts are written only on these transitions *(my call)*.

**The quarantine is closed** by the `ConfigApplied` that drops its identity.
That fact exists already, and the same step's `CheckRemoved` closes the
frozen alerts, now honestly, because the check is gone. No new closing fact
is needed.

### Live

**Which quarantines get a fact.** Every `Check` that is quarantined while
the store runs live gets a fact. This includes a warm-up quarantine of an
identity that is being applied, since that check is configured but blind
from the start. A projection that is not a `Check` gets none *(my call)*:
it has no identity, and its problem could never close. Whether the store is
live or replaying is an explicit mode, so `_quarantine` never appends during
replay *(my call)*.

**The quarantine fact is written right away.** `_quarantine` appends
`CheckQuarantined` as soon as the check is taken out of dispatch *(my
call)*. The invariant is: **after L, the check sees nothing**. Other records
may lie between L and F. The rest of L's batch record, or the other parts of
a delivery round, can sit there, and that is harmless, because the check is
already out of dispatch and was drained by the salvage rule at the moment
of quarantine.

**When delivery is failing.** Delivery has a two-state machine *(my call)*:

- **`DeliveryFailing`** is written when a round ends with a failure while
  no delivery problem is open. A round that sends some notifications and
  then fails is a failure: its `Delivered` comes first, then `Failing`. The
  fact names the notification that failed by its full identity (check,
  version, group, LSN), not by LSN alone.
- **`DeliveryRestored`** is written when a round ends without a failure
  while the problem is open. This includes a round with nothing pending.
  After a restart, owed decisions may have been superseded (a later
  `CheckRemoved`), so pending can empty without anything being sent. The
  problem must still close.

**Facts are audited with their batch.** The facts written during a batch or
a delivery round go into that batch's audit order, sorted by LSN with
everything else *(my call)*. Auditing F on its own would move `audited_to`
past decisions that are not yet audited, and a crash would lose them for
good (ADR 0031).

**A failed append fails the store.** If any fact's append fails, the store
fails stop, as for any other log write.

### Recovery

**A pre-pass reads the quarantine facts** *(my call)*. Before replay, it
collects every `CheckQuarantined` from the snapshot and the retained
records. Replay then quarantines each of those checks **at L itself**, live
or not, so the check never applies L or anything after it. Without the
pre-pass, an environmental error that doesn't repeat would let the check
run past L on replay, possibly through a drain, and those decisions would
then have to be undone. The pre-pass reads the log twice. Correctness comes
first (ADR 0022).

**A fact for an identity that isn't configured is a no-op.**

**A fact whose `at` is not below its own LSN is refused.** The log is
inconsistent, and the medium is left unchanged.

**Recovery writes a missing fact.** If replay quarantines a configured
check with no fact (a crash between L and F), recovery appends the fact
after replay and before delivery, just as it already appends a
`ConfigApplied`. Otherwise a deterministic bug plus a crash in that window
would be silent again.

An environmental error plus a crash before F leaves no fact and no
quarantine. Something that was never durable did not happen.

**Delivery state comes from the last delivery fact.** If the last one is
`DeliveryFailing`, the problem is open after a restart. The first round
then restores it or keeps it open.

**Quarantine errors are values.** A quarantine's error is stored and
restored as a value: type name plus message, bounded. It is never an
exception object. `Quarantine.error` becomes that value type *(my call)*.

### Where the open problems live

A `Problems` projection holds the open problems. It is fed by the facts
(and by `ConfigApplied`, for closing), live and on replay alike. It is part
of the snapshot.

- **Snapshot format.** The version is bumped, and older snapshots are
  refused *(my call)*: no legacy compatibility, since nothing is deployed.
- **Restoring.** `_restore` re-quarantines the snapshot's quarantined
  identities, and throws away whatever their warm-up decided.

### `GET /status`

**How it reads the state** *(my call)*. Only the writer thread touches the
store. After every batch and every delivery round, the writer publishes an
immutable view of the open problems and the numbers `impact` needs: frozen
alerts per check, pending count, the oldest pending LSN and `durable_lsn`.
The HTTP handler reads the last published view.

The other options were rejected:

- **Asking through the writer queue.** It would answer 503 exactly when the
  queue is full, and it would wait behind a slow `notify()`.
- **A lock shared with the writer.** It would break the single-writer
  invariant.

So `/status` may be one batch or round stale, and it says how stale with
`as_of_lsn`. A writer stuck in `notify()` shows up as an `as_of_lsn` that
stops moving, which a monitor can watch.

Served by `serve`, next to `/health`:

- `/health` answers whether the process is up.
- `/status` answers whether gregoreo is doing its job.

The body is JSON:

```json
{"status": "ok" | "degraded",
 "durable_lsn": 918273, "as_of_lsn": 918273,
 "problems": [{"id": 917005, "kind": "check_quarantined",
               "subject": "high_latency@3f9a1c",
               "since": {"lsn": 917005, "at": "2026-12-11T14:02:11Z"},
               "cause": {"lsn": 917004, "series": "...", "timestamp": 1765461731000, "value": 0.42},
               "error": "ZeroDivisionError: float division by zero",
               "impact": "the check is blind; 2 open alerts frozen",
               "remedy": {"text": "fix the check and deploy a new definition, or re-arm it",
                          "actions": [{"action": "rearm_check", "check": "high_latency@3f9a1c",
                                       "available": false}]}}]}
```

The problems are sorted by `since`, so the first one is usually the cause
of those after it. The admin API is our own, not Prometheus-compatible.

### The audit

Each fact gets its own `AuditKind`, three in total. Each is built from the
fact alone, at its LSN. The query process and MCP read problems from here.

## Testing (ADR 0024)

- 100% branch coverage, with and without the fuzz file.
- **Crash sweeps** (`for_each_failure`) over each fact's append. Every crash
  point recovers to "no fact" or "fact", and the store agrees with it.
- **The environmental case**, the reason for writing quarantines down: a
  check that raises live but not on replay ends up quarantined at the same
  L after a restart, with the same pending and delivered decisions.
- **The missing-fact case:** a crash between L and F gets its fact written
  by recovery.
- **Delivery:** a notifier that fails, then recovers, gives exactly one
  `DeliveryFailing` and one `DeliveryRestored`, however many rounds fail in
  between. A restart while failing keeps the problem open.
- **Fuzzing:** every new record decoder and audit entry is fuzzed.
- **A refusal test per new recovery check,** each leaving the medium
  unchanged.
- **The equivalence machine** gains "raise in apply" and "the notifier
  fails or recovers" steps. Live and recovered stores agree on problems,
  decisions and open alerts.
- **`/status`:** a real server on port 0 answers 200 or 503, and each
  problem kind is pinned with its exact fields.

## Documentation

- A new ADR, "problems are facts", refines ADR 0007 and ADR 0006 (delivery
  stays "never skips"; failing is now visible).
- The README gets the quarantine paragraph and `/status`.
- `event-storming.md` and the Miro board get the facts and the `Problems`
  projection.

## Left to the builder

- The payload layouts, in the style of the other records.
- The bound on error text.
- The wording of `impact` and `remedy`.
