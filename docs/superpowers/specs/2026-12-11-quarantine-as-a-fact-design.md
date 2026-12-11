# A check's quarantine is a fact: in the log, in the audit, and an alert

Status: draft, 2026-12-11. Follow-up 1 of 2; re-arming a quarantined check
(follow-up 2) is out of scope. Built on its own branch, after remote write
is merged.

## Why

When a projection's `apply` raises, the store quarantines it (ADR 0007): it
is taken out of dispatch, and decisions from records before the failing one
are still delivered. Today that leaves only a `logger.error` behind:

- **Nobody is told.** A quarantined check is blind and silent. For an
  alerting system, that is the worst way to fail: the absence of alerts
  looks like health.
- **The audit can't explain it.** The audit is meant to hold every domain
  event, so that a reader (and later the MCP server) can answer "why did no
  alert come?". `AuditKind` has nothing for a quarantine.
- **Live and restarted states can differ.** Replay re-derives the quarantine
  by hitting the same record. An environmental error (out of memory) may not
  repeat on replay, so after a restart the check runs again with a state it
  never had live (the cost ADR 0007 accepted).

## Goals

1. A quarantine is a **fact in the WAL**, and replay obeys it: a restarted
   store has the same quarantines, at the same LSNs, whatever caused them.
2. It is an **audit entry**.
3. It is a **system alert**, delivered at least once through the same path
   as check decisions, open until the quarantined check is replaced.

## Non-goals

- Re-arming a quarantined check without replacing it (follow-up 2).
- Routing system alerts to anyone other than the notifier that gets check
  decisions; per-team routing does not exist yet.
- The no-data system alert. This design sets the pattern it will follow,
  but does not build it.

## Anti-goals

- **A false "resolved".** The alerts the check had open stay open, frozen
  (the user's decision, option (a)): closing them would tell the on-call
  that something resolved when nothing did. The system alert says they are
  frozen.
- **Replay that writes.** Replay obeys logged quarantines and never appends.
- **A quarantine that depends on the clock.** Everything comes from LSNs.

## Approaches

- **A, chosen by the user: a fact in the WAL that replay obeys.** Live,
  after the failing record L is durable and its `apply` raised, the store
  appends `CheckQuarantined` as a record of its own. On replay, that record
  quarantines the projection and drops its decisions with `lsn >= L`, exactly
  as live. A deterministic bug already quarantined the projection at L
  during replay, so the record changes nothing then. An environmental error
  that does not repeat leaves the projection running past L on replay, and
  the record then takes it out; the decisions it made from L on are dropped,
  as they were live. Either way the state equals the live one.
- **B, rejected: audit and alert derived on replay, nothing in the WAL.**
  Less code, but the environmental gap stays, and the audit could describe a
  quarantine that a restarted store no longer has, which contradicts the
  WAL being the source of truth.
- **Rejected without a vote: an entry in the failing record.** The
  projection sees a record only after it is durable, so nothing can be
  added to it.

## Design

Calls marked *(my call)* were settled after the builder check. They are
listed for the user to review.

**Scope: checks.** Only checks get the fact and the alert *(my call)*. No
other kind of projection exists in production code. A non-check projection
has no identity in the config, so its alert could never close. It is still
quarantined as today, with a log line.

**The fact.** `CheckQuarantined` is a `DomainEvent` with these fields:

- the check's identity (name and content hash);
- `at`, the LSN L of the record whose `apply` raised;
- the cause: the series, timestamp and value of the sample being applied.
  It is absent when the failing entry was not a sample, such as a
  definition or a config;
- the error as text: type and message, bounded.

The cause travels in the payload *(my call)*. That way the audit's live path
and its catch-up path build the same bytes from the fact alone (ADR 0031),
and the audit never has to read L back from the log, which retention may
have deleted.

It is a record of its own, synced on its own. Its codes (record type, audit
kind) are chosen once this branch is rebased onto merged remote write, after
the HA codes.

**Live: the fact goes in immediately.** `_quarantine` appends the fact right
away, inside dispatch *(my call)*, so its LSN F follows L directly. In
`append_batch` it lands between the batch's records, and the check sees
nothing after F. No `Delivered`, `ConfigApplied` or snapshot can fall
between L and F. If the append fails, the store fails stop.

**Recovery writes a missing fact.** When replay re-derives a quarantine for
which no fact exists (a crash between L and F), recovery appends the fact
after replay *(my call)*. Delivery starts after that, just as recovery
already appends a `ConfigApplied`. Without this, a deterministic bug plus a
crash in that window would be silent again. This is the one write recovery
makes. The replay loop itself never appends.

An environmental error plus a crash before F leaves no fact, and a restarted
store runs the check normally. A quarantine that was never durable did not
happen.

**Replay obeys the fact.** A `CheckQuarantined` for an active check
quarantines it with the salvage rule (decisions with `lsn < L` kept). Live,
the check makes no decisions between L and F. On replay, everything it
decided from L on is dropped, before any drain. The fact is a no-op in two
cases:

- for a check already quarantined at L;
- for an identity that is not configured.

A fact whose `at` is not below its own LSN is refused: the log is
inconsistent, and the medium is not changed.

**The snapshot.** The snapshot carries the quarantined identities with
their L, F, cause and error. `_restore` re-quarantines them by identity, and
throws away anything their warm-up decided. The snapshot format's version is
bumped, and older snapshots are refused *(my call)*. That is in line with
"no legacy compatibility": nothing is deployed.

**The system alert.** This is a new notification type, `CheckQuarantined`,
for the same reasons `CheckRemoved` has its own *(my call)*:

- **Position.** Its LSN is F, where the decision is durable, not L. Delivery
  position, pending order and audit catch-up all assume a notification sits
  at or after the point it was decided. It carries L as a field.
- **What it identifies.** (check, version, F) identifies it.
- **What it says.** It carries the cause and the error, and says that the
  check's open alerts are frozen.
- **Wiring.** It is wired through every place the `Notification` union is:
  - `Delivery.of`;
  - the `Delivered` wire kinds;
  - the snapshot codec;
  - the store's `_order` and `_identity`;
  - the `Notifier` protocol;
  - the audit's `DeliveredEntry`.
- **Tracking.** `OpenAlerts` tracks it in its own structure: the set of
  identities with an open quarantine alert. That set is part of
  `OpenAlertsState` and the snapshot. It does not use a pseudo-group *(my
  call)*.
- **Closing.** No separate resolve exists *(my call)*. When the identity
  leaves the config, the `CheckRemoved` that follows closes everything the
  identity had: its frozen alerts and its quarantine alert alike.
  `CheckRemoved` already means "all of them", so a receiver needs no new
  closing message. `OpenAlerts` clears the identity from its set in the same
  step.

**The audit.** `AuditKind.CHECK_QUARANTINED`, one per fact, at F, built from
the fact alone. The notification's delivery is audited through the existing
`DeliveredEntry`. It gets no second new kind.

## Testing (ADR 0024)

- 100% branch coverage, with and without the fuzz file.
- A crash sweep (`for_each_failure`) over the quarantine's append: every
  crash point recovers to either "no fact, replay re-derives" or "fact,
  replay obeys", never anything else.
- **The environmental case**, the reason for this design: a check that
  raises live and not on replay ends up quarantined at the same L after a
  restart, with the same pending and delivered decisions.
- The decoder of the new record and its audit entry are fuzzed.
- A refusal test per new recovery check, each leaving the medium unchanged.
- The equivalence machine gains a "raise in apply" step: live and recovered
  stores agree on quarantines, decisions and open alerts.

## Documentation

ADR 0007 is refined by a new ADR: the decision, options A and B, the frozen
alerts. The README's quarantine paragraph, `event-storming.md` and the Miro
board get the new event and notification.

## Left to the builder

- The payload layout, in the style of the other records. The codes come
  after the rebase onto merged remote write.
- The bound on the error text.
- The message wording of the system alert.
