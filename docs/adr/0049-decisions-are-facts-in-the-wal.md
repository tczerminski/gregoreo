# 49. Decisions are facts in the WAL: every edge of a series' lifecycle, in its sample's record

- Status: Proposed (draft; finished with the change that implements it)
- Date: 2026-12-15
- Refines: [0001](0001-wal-is-the-source-of-truth.md) (a decision is now a
  record, not only a replay's result), [0031](0031-audit-log.md) (the audit
  holds the recorded decisions), [0045](0045-query-process-and-explain.md)
  (PENDING and RESOLVING are read from facts)
- Supersedes: the earlier direction that PENDING facts would be derived and
  kept in the audit only

## Context

A check's decision exists today in three weaker forms:

- it is recomputed on every replay;
- it is copied to `audit.log` by `ingest`, for the alert-level change only;
- for PENDING and RESOLVING it is not recorded at all.

So the explorer can show how long an alert fired, but not how long it waited
to fire, nor the waits that never fired ("why was I NOT alerted"). Neither
can a replay tell whether it still decides what was decided live.

## Options

1. **Decisions stay derived.** Replay is the record. A change of `evaluate`
   silently changes history, and PENDING stays invisible.
2. **Decisions in the audit only.** The audit becomes a second source of
   truth that the WAL cannot check.
3. **Decisions in a DECISIONS record after the batch's records.** This costs
   one more sync per deciding batch. A crash between the two records leaves
   samples without their decisions.
4. **Decisions in the same EVENTS record as their sample.** The check decides
   tentatively before the write, beside itself, as the registry already does
   (`RecordBatch`). After the record is durable, `apply` decides again and
   the two are compared.

## Decision

Option 4.

- **Every decision a sample causes is a domain event in that sample's
  record.** There are two:
  - `SeriesPhaseChanged`, for every edge of the per-series lifecycle
    (PENDING entered or cancelled, FIRED, RESOLVING entered or cancelled,
    RESOLVED, a window restarted after a gap);
  - `AlertChanged`, for the alert going OK ↔ FIRING.

  A unit is `[HaLeaderChanged?, SeriesDefined?, SampleAppended,
  decisions...]`: durable together or not at all.
- **The lifecycle is one finite state machine with one transition table**
  (`domain/checks/phases.py`). A pair not in the table is refused by the
  event, by both decoders and by the check.
- **Replay recomputes and compares.** A check whose recomputed decisions
  differ from the recorded ones is quarantined at the sample's LSN, through
  the existing `CheckQuarantined` fact (`DecisionMismatch`). Rule: a change
  of what `evaluate` decides must change the check's definition, and so its
  identity (ADR 0026).
- **Every edge is recorded, in the WAL and in the audit.** There is no
  aggregation in the WAL, so recorded == folded stays exact. Aggregation,
  if a measured number asks for it, is an audit-side policy.
- **Only decisions of a sample are recorded.** A config's announcements and
  a drop's closings stay derived at their own record's LSN, as today. They
  are the next step of the same decision.
- **The snapshot format number becomes 6.** A data directory of version 5 is
  refused by number. No reader of 5 is kept while nothing is deployed
  (ADR 0042).

## Consequences

- `evaluate` runs twice per sample on the live path (once tentatively, once
  applied) and once on replay. That is a constant factor in the readable
  reference (ADR 0022). The Rust port may commit the tentative overlay
  instead, tested against this one. Syncs per batch stay 1, held by an
  op-count test.
- There is no re-arm yet. A release that changes what `evaluate` decides
  without changing the definition quarantines the affected checks at the
  next start, and they stay quarantined.
- Flapping costs bytes in both logs. The measured numbers are added here
  when measured (bytes only; ADR 0046).
- The explorer reads PENDING and RESOLVING from facts: lanes, durations and
  near-misses. The marble fold becomes its differential oracle.

## The audit side

Each recorded decision is audited too, since the audit holds every domain event except raw samples and definitions:

- **A lifecycle edge (`SeriesPhaseChanged`)** becomes a `PhaseEntry`, audit kind 13. There is one layout for every edge. An edge that opens no window writes HAS_WINDOW 0 with SINCE 0 and COUNT 0, and any other value is refused. The series is written once, in its cause (the sample's labels, or the dropped series), and never repeated in the entry.
- **An alert change (`AlertChanged`)** is audited as the same kind-0 `TransitionEntry` that an `AlertTransition` produces for the same decision, byte for byte. Readers of the audit see one kind of transition whichever path produced it.
- **Order at one source LSN:** by identity ascending. Within one identity, its phase entries come first, then its transitions. So the audit tells why a series moved before it tells what the alert did.

Options for the alert change were a new kind (two kinds for one meaning in the audit), or this reuse. Decided: reuse, because the audit's language already names it.
