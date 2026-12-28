# 56. Evaluation semantics number: a change of what `threshold` decides is a new identity for every check

- Status: Accepted; amended 2026-12-26 by
  [0085](0085-a-checks-definition-is-a-fact.md) (a second reason to raise the number) and
  [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md) (a bump redefines each check);
  amended 2026-12-27 by
  [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md):
  what a bump does to an open alert, and that a start defines no check anew
- Date: 2026-12-16
- Refines: [0026](0026-config-from-the-repo-identity-and-config-applied.md)
  (what a check's version hashes),
  [0049](0049-decisions-are-facts-in-the-wal.md) (what a release that
  changes `evaluate` meets on replay)

## Context

A check's identity is its name and a hash of its definition (ADR 0026):
every parameter that changes what it decides. The code that decides is
not in it. A release that changes what `ThresholdCheck.evaluate` (or the
phase machine under it) decides for the same parameters leaves every
version as it was.

Since decisions are recorded (ADR 0049), replay compares what `apply`
decides again with what the log holds. Such a release meets, for every
check, its own recorded decisions, decided by the old code. Where one
differs in the active segment, the check is quarantined for a
`DecisionMismatch`, with no re-arm: the way back is removing it from the
config and adding it again, two restarts. There is one check type (ADR
0043), so the change hits every check at once: a fleet-wide quarantine,
`/status` answering 503, alerts frozen where receivers last heard them.

ADR 0049 rests the comparison on a rule, "a change of what `evaluate`
decides must change the definition". Nothing in the code made that rule
hold.

## Options

1. **Leave it to the rule.** Whoever changes `evaluate` remembers to change
   every definition. Forgotten, the fleet is quarantined, and only for the
   checks whose differing samples are still in the active segment; the
   others carry on with a state the old code built.
2. **Hash the code.** The version would move with every edit of the module,
   a comment or a refactor included, so every release would be a new
   identity for every check, whether or not anything decides differently.
3. **One number for what `evaluate` decides, in the definition.** Bumped
   by the change that alters a decision; kept by one that doesn't.
4. **Quarantine the fleet, then re-arm.** Needs re-arm, which does not
   exist, and still freezes every alert until each check is re-armed.

## Decision

Option 3.

- `gregoreo.domain.checks.threshold.EVALUATION_SEMANTICS`, an int, 1 today.
- `ThresholdCheck.definition()` holds it as `"semantics"`, right after
  `"type"`. It belongs to the release, constant within a process, so it is
  fixed when the check is built (or first asked): a check's version is
  computed once and kept, since hashing the definition at every read was
  work per sample. It is hashed with the rest, so it is part of every
  threshold check's version:

  ```json
  {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "matcher": {
      "job": "api"
    },
    "threshold": 90.0,
    "debounce": {
      "ms": 10000
    },
    "resolve_debounce": null,
    "max_gap": null
  }
  ```

  hashes to `cpu_high@f28eb6c4bca665e9`.
- **When to bump it:** with any change to what `evaluate` or the phase
  machine decides for some input: a new edge, another window rule, another
  treatment of NaN, a gap or a boundary value. **When not to:** a change
  that decides the same for every input (a refactor, a comment, a faster
  path). The release test tells the two apart: every fixture log of the
  suite is replayed, and none may be quarantined.
  Amended 2026-12-26: it is also raised if `check_of` is to refuse a definition it accepted
  under the number, as the log may hold one (ADR 0085). A stricter rule that is asked at the way
  in alone, of new definitions, keeps it.
- It describes the code, not the check, so nobody chooses it: a client states the
  number of the release it defines for, and any other is refused.

## Consequences

- A bumped release runs no check until a client defines it anew, under a new
  identity. Until then each is quarantined and shows in the problems (amended
  2026-12-28, below; a start used to define each one itself). Receivers hear
  every alert that is still firing again, once.
- Forgetting the bump is what it was before: a `DecisionMismatch` for each
  check that meets a differing sample in its active segment.
- Every identity's hash moved once with this change. Nothing is deployed,
  so no log holds the old ones (ADR 0042).
- A second check type, if one ever came (ADR 0043 says none will), would
  carry its own number.

## Amended 2026-12-27: an alert opens again at a sample

A check defined anew closes its open alerts, and announces none (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)): each
opens again at the next sample of its series, or after its debounce. The number itself stays 1 with that
change, though a check is given other samples than before: no log written under the older rule
exists, as nothing is deployed (ADR [0042](0042-local-recovery.md)). With logs deployed, such a change is a new number.

## Amended 2026-12-28: a bump quarantines each check until a client defines it anew

A start writes no definition any more (ADR [0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)),
so the start after a bump has the definitions of the number before, which it cannot run. Each check
is quarantined at its definition (`InvalidDefinition`, naming the number), once, and `/status` is
degraded. Its open alerts stay as they are until a client reports the definition under the new number,
which closes them. The fleet is blind for that time, and says so. Nothing is decided by a rule that nobody
defined. Whoever deploys such a release defines the checks right after its start.

**What nobody was told yet is lost at that start.** A quarantined check is owed nothing, so `/status`
counts 0 owed and no receiver hears:

- of an alert that was still owed: it is open, and nobody knows;
- of an `ok` that was still owed: receivers have the alert as firing, and to `ingest` it is open again.

The closing of either comes when a client defines the check anew, and not before. So before such an
upgrade, stop what sends samples and let `deliver` go on until `/status` counts 0 owed.

How many open alerts `/status` counts for such a check depends on where the start reads from: from a
snapshot, an alert that nobody was told of counts, and in a replay of the whole log it does not, as the
check that decided it cannot be run. The page lists it as open either way, from the audit. Known and left:
it is the count of a check that is out, once for such a release.

**That start syncs the log once for each check,** as each quarantine is a record of its own: with 2,000
checks 2,007 `fdatasync`, before anyone is served. Accepted: it happens once for a release that changes
the semantics, and never at another start.
