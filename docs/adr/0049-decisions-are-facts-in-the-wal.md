# 49. Decisions are facts in the WAL: every edge of a series' lifecycle, in its sample's record

- Status: Accepted (the read side, the explorer's lanes, is planned); amended 2026-12-26 by
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md): a returning check is
  compared past the last fact that ended it;
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  which decisions a replay compares
- Date: 2026-12-15
- Refines: [0001](0001-wal-is-the-source-of-truth.md) (a decision is now a
  record, not only a replay's result), [0031](0031-audit-log.md) (the audit
  holds the recorded decisions), [0045](0045-query-process-and-explain.md)
  (PENDING and RESOLVING are read from facts),
  [0038](0038-problems-are-facts.md) (an environmental error and a crash
  before its fact may now leave a quarantine)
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
  - **The quarantine.** The check is quarantined at the mismatching
    sample's LSN, that sample its cause, as if its `apply` had raised
    there: live in the same write; on replay, the fact is written after
    recovery, as for any quarantine replay makes, and a second start obeys
    it and writes nothing. The error is `DecisionMismatch`, its message
    `recorded <decision or "nothing"> / recomputed <decision or
    "nothing">`: the first difference at that sample in canonical order,
    even when it is found only at the next entry ("recomputed but not
    recorded"). One quarantine per check: its later differences write
    nothing. The other checks go on deciding. `gregoreo verify` reports
    every quarantine its read-only replay finds, one line each, and still
    exits 0: the log is not damaged. Options were stopping the store (one
    check's bug stops every alert of the shard, at every start), logging
    it (silent, which the record exists to prevent), or a new fact that
    records the mismatch and keeps the check running (a new WAL entry type
    and audit kind, and a format number bump). Cost: a check whose release
    changed what `evaluate` decides stays quarantined until it is replaced
    (the way back is below, under "What the comparison sees"); the
    evaluation-semantics number (ADR
    [0056](0056-evaluation-semantics-number.md)) turns such a release into
    a new identity for every check instead.
  - **What the comparison sees: the active segment only.** A check with a
    snapshot section sits out until the newest snapshot, and any other
    check is not compared before it either, since nothing is applied until
    the snapshot is restored. So a start compares the decisions recorded
    from the newest snapshot on, and `verify`'s full read sees no further.
    A changed `evaluate` that differs only on samples behind the newest
    snapshot is never seen; after the next roll its state is in the
    snapshot and nothing can see it again. The comparison is a detector
    with a window of one segment, not a proof that history replays. The
    release test is the suite's own: every fixture log replayed, none
    quarantined. Options were comparing from the oldest retained segment
    (a replay of the whole retained log at every start, which a local
    start avoids, ADR 0042) or this. Cost: a mismatch behind the newest
    snapshot goes unseen.
  - **The way back from a quarantine.** There is no re-arm yet. Remove the
    check from the config and restart; add it back and restart. The first
    `ConfigApplied` closes its alerts (`CheckClosing`), the second adds it
    as new: it warms up over the hot tail and its firing alerts are
    announced again. Its state before the hot tail is lost. A new
    definition (a changed parameter, or a new evaluation-semantics number)
    is a new identity and comes back the same way in one restart.
  - **Where a sample's comparison ends.** At the first entry after the
    sample that is not one of its decisions (the next sample, a drop, a
    config, the end of the batch or of the log), before that entry
    applies. On replay a `ConfigApplied` is applied outside dispatch, so
    there the comparison ends at the next entry dispatched instead, with
    the same outcome: a config applies no sample and forgets no labels; a
    check it keeps is quarantined at the sample as before, and one it
    removes is skipped, as the fact would be out of force. A drop would
    take the sample's labels, which the quarantine's cause names, and a
    later sample would move the check past the state a quarantine at this
    sample keeps. Options were ending it when the next sample opens, after
    its checks applied it (both of those go wrong), or carrying the labels
    in the mismatch (fixes the first only). Cost: one check of every
    entry.
  - **Its recorded decisions at that sample are audited.** They are what
    ran live and may have been delivered: the WAL is the truth, and the
    mismatch says only that replay no longer agrees with it. Its decisions
    at later samples are inert (below). Options were making them inert too
    (an audit missing what was delivered, and a restart that obeys the
    fact after a crash before the write's audit would audit other entries
    than the live write did) or this. Cost: the audit shows decisions a
    fixed check would not make; the quarantine beside them says why.
  - **An environmental error and a crash before its fact.** ADR 0038 had
    it leave nothing. When the error hit while deciding too, the record
    lacks what a clean replay decides at that sample, so the start now
    quarantines the check there as a `DecisionMismatch`. When only `apply`
    hit it, replay reproduces the record and nothing is written, as
    before.
- **Every edge is recorded, in the WAL and in the audit.** There is no
  aggregation in the WAL, so recorded == folded stays exact. Aggregation,
  if a measured number asks for it, is an audit-side policy.
- **Only decisions of a sample are recorded.** A config's announcements and
  a drop's closings stay derived at their own record's LSN, as today. They
  are the next step of the same decision.
- **The snapshot format number becomes 6, and the audit gets one.** A data
  directory of the format before is refused by a number, never as damage,
  and left as found: a start, `verify` and the audit's follower alone. A
  start scans `audit.log` before it reaches a snapshot, and an older audit
  holds alert transitions with no phase entry before them, which this
  format calls damage; `query` reads the audit alone. So the audit's header
  now begins with its own format number (ADR
  [0031](0031-audit-log.md), "Amendment: a format number"). Options were
  that number, or reading the snapshot's number before the audit is
  scanned (smaller, but `query` would still report damage). No reader of
  an older format is kept while nothing is deployed (ADR 0042).

## Decided while implementing

- **A unit too big for one record refuses its sample.** A sample's
  decisions are part of its unit, and a unit never spans records (a reader
  holds a decision to the sample BACK entries before it, in the same
  record). A new series with very long labels that fires at once (its
  definition, the sample, the phase change and an alert change naming a
  long group) can pass 64 KiB. Options were splitting a unit across
  records (BACK would then cross records, and a crash between them leaves
  a sample without its decisions) or refusing the sample as unencodable,
  undoing its tentative decisions. Decided: refuse. Cost: such a sample is
  lost; the series' next sample, deciding nothing, fits.
- **A raise while deciding.** A check whose tentative `decide` raises at a
  sample records nothing for the rest of its batch: its overlay may be half
  written. Its decisions for the batch's earlier samples stay: they came
  from a state still trusted, are encoded with their samples already, and
  a replay reproduces them. Once the raising sample is durable, the check
  is quarantined there, before the sample is applied, as if `apply` had
  raised. If the log refuses that sample, the raise is taken back with it,
  silence included: nothing of it happened, and `apply` decides the
  batch's later samples as if it never was. Options were undoing the
  check's whole batch (its earlier units are encoded) or this. Cost: what
  the raising batch left open (a definition written before the raise) stays
  for the rest of the batch, unread: the registry may reuse the refused
  series' ID, but a series defined in the batch goes only to the checks
  that observe it, and each of those defines it afresh; a check that
  doesn't observe it is never asked about that ID. The overlay dies with
  the batch.
- **One order for one sample's decisions.** The WAL and the audit both
  order them by the identity as one string, `check@version`. The tuple
  `(check, version)` would differ from it for names one of which extends
  the other (`"a" < "a-b"`, but `"a-b@…" < "a@…"`, since `-` sorts before
  `@`). Options were each log by its own key (two comparators, in every
  reader and in the Rust port) or one. Decided: one, while the format
  changes anyway. Cost: none past this change; the encoder and the decoder
  of the WAL refuse any other order.
- **An alert change needs its phase change.** The WAL holds an
  `AlertChanged` only right after a phase change of its identity that
  crosses FIRING the same way. A check type that records no phase change
  can therefore record no alert change: the encoder refuses the unit, and
  so the sample, with a `ValueError`, and the check is not quarantined.
  `threshold` never gets there (an illegal move raises while deciding,
  which quarantines). Options were quarantining the check instead or
  refusing the sample. Decided: refuse the sample. Cost: such a check
  type's bug costs the sample it decided on, not only the check.
- **Catch-up by cause.** A recorded decision is audited at its sample's
  LSN, not its own, so recovery compares a decision's cause with the
  audit's last SOURCE_LSN: a decision whose sample the audit already holds
  is skipped by the audit's append, which drops anything at or below its
  last SOURCE_LSN. Options were auditing a decision at its own LSN (an
  entry that no longer sits with the sample that explains it) or this.
  Replay keeps what it derives for the audit by the same rule: only
  entries whose cause is past the audit's last SOURCE_LSN, so a start on
  a whole audit holds none of the hot tail's decisions, and one whose
  audit lost its last write hands over exactly that write.
- **A decision recorded once its check was quarantined is inert.** A
  sample's decisions are decided before the write, so they can't know that
  `apply` will raise at an earlier sample of the same batch, or at that
  sample itself, and once the
  record is durable they can't be unwritten. A decision whose check was
  quarantined before its sample, or at it for any reason but a
  `DecisionMismatch` (above), stays in the WAL and is nothing
  else: not compared, not audited, given to no projection, live and on
  replay alike. A quarantined check is frozen with its open alerts, and the
  audit must not say one resolved while the store holds it firing. Only a
  check whose tentative side and `apply` disagree gets here, which the
  check contract forbids. Options were also refusing such entries in the
  decoders, or flagging them for readers (more code, for no reader that
  needs it), or this. Cost: dead bytes in the WAL for a broken check.
- **Which decisions are compared.** Those of an identity that is applied
  and whose history is continuous with the one that recorded: past the
  last `ConfigApplied` (in the retained log) that left the identity out.
  A check re-added, or whose quarantine a `ConfigApplied` closed, warms up
  over the hot tail and decides where the record holds nothing of it.
  Options were comparing every applied identity (such a check would be
  refused at the next start) or this. Live, every check is past that
  point. A check warming up, held until its snapshot, before the hot tail
  or quarantined is not compared at all. Cost: a returning check's
  decisions before its `ConfigApplied` are not checked against anything.

## Consequences

- `evaluate` runs twice per sample on the live path (once tentatively, once
  applied) and once on replay. That is a constant factor in the readable
  reference (ADR 0022). The Rust port may commit the tentative overlay
  instead, tested against this one. Syncs per batch stay 1, held by an
  op-count test. Per sample and per routed check, measured on a steady
  workload: 2 `evaluate` calls (1 before), 2 phase-machine steps (0 before),
  1 ledger comparison; per recorded transition, 2 events encoded and 2
  audit entries (a lifecycle edge and an alert change). The work per sample
  depends on the checks a sample is routed to, never on the checks
  configured: a check's version is computed once, and only routed checks
  are asked for their identity, held by op-count tests.
- There is no re-arm yet. A release that changes what `evaluate` decides
  bumps the evaluation-semantics number (ADR
  [0056](0056-evaluation-semantics-number.md)), so every check is a new
  identity, warms up and is announced again. A release that forgets to
  quarantines each check that meets a differing sample in its active
  segment, and they stay quarantined until removed and added back.
- Flapping costs bytes in both logs, measured in
  `docs/bench/flapping.md` (bytes only; ADR 0046). Per edge, for a check
  name of n bytes and a series whose labels encode to L bytes:
  - `.seg`: 45 + n (53 B for n = 8);
  - `.col`: 2.5 B (edges in step with the samples) to 5.5 B (edges at
    random). The threshold set before measuring was 16 B; it is not met,
    so recording every edge in the WAL stays;
  - the audit: 65 + n + L (115 B for L = 42), plus 18 B of framing when
    the edge is a write of its own. Against about 1.1 B for a compacted
    sample, the audit grows faster than the compacted data once about
    0.85% of samples are edges: about 85 series of 10 000 flapping on
    every sample. That trigger is met by arithmetic for a noisy fleet, so
    audit retention or summarising is a requirement of the chunked audit,
    not an option.
- The explorer reads PENDING and RESOLVING from facts: lanes, durations and
  near-misses. The marble fold becomes its differential oracle.
- A lifecycle edge (`PhaseEntry`) is an audit entry but no fact row
  (`NOT_FACT_ROWS` in `facts.py`): edges come at sample rate and as rows
  would bury a check's own facts. The live delta skips them, and the
  series-phase fold shows them as lanes. A row per edge was the other
  option.

## The audit side

Each recorded decision is audited too, since the audit holds every domain
event except raw samples and definitions:

- **A lifecycle edge (`SeriesPhaseChanged`)** becomes a `PhaseEntry`,
  audit kind 13. There is one layout for every edge. An edge that opens no
  window writes HAS_WINDOW 0 with SINCE 0 and COUNT 0, and any other value
  is refused. The series is written once, in its cause (the sample's
  labels, or the dropped series), and never repeated in the entry.
- **An alert change (`AlertChanged`)** is audited as the same kind-0
  `TransitionEntry` that an `AlertTransition` produces for the same
  decision, byte for byte. Readers of the audit see one kind of transition
  whichever path produced it.
- **Order at one source LSN:** by identity ascending, as the string
  `check@version`, the WAL's order too (see "One order for one sample's
  decisions"). Within one identity, its phase entries come first, then its
  transitions. So the audit tells why a series moved before it tells what
  the alert did.

Options for the alert change were a new kind (two kinds for one meaning in
the audit), or this reuse. Decided: reuse, because the audit's language
already names it.

Amended 2026-12-21: `RecordBatch` is `RecordScratchpad`, ADR 0066.

Amended 2026-12-26: there is no `ConfigApplied` (ADR
[0026](0026-config-from-the-repo-identity-and-config-applied.md)). Decisions are compared past the
last fact in the retained log that ended the identity: its `CheckRemoved`, or a `CheckDefined` of
another version of its name. Both are dispatched, so a sample's comparison ends at them as at any
other entry. On the way back from a quarantine the first restart writes the removal, which closes the
alerts, and the second a definition. (Until 2026-12-27 a definition also announced the alerts that
fired. None does now, ADR
[0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md).)

## Amended 2026-12-27: a life is compared from its beginning

A check that comes back begins a new life with nothing seen (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)), live and on replay alike.
So its decisions are compared from its definition on, and no rule has to leave out those of a warm-up. A
version that ended in the hot tail runs on replay too, and is compared to its end. A mismatch there
writes no fact, as it is no problem of today.

The way back from a quarantine is the same: remove the check and add it again. It begins anew, and its
alert opens at the next sample over the threshold.

"Decided while implementing" says of a unit too big for one record that the series' next sample, deciding
nothing, fits. That is not so: the decisions of a refused sample are undone, so the next sample over the
threshold decides them again and is refused again. ADR 0089 has the numbers.
