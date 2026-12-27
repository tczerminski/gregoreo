# 67. Facts form a causal graph: each fact names the earlier facts that caused it

- Status: Accepted (direction; each fact kind implements it when it is added or
  changed); amended 2026-12-24 by
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md): the port exists, and
  "reported" is the one word for what comes through it; amended 2026-12-25 by
  [0082](0082-delivered-names-its-notifications.md): the delivery facts carry no cause yet;
  amended 2026-12-26 by [0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md):
  the first fact with a role, and no `ConfigApplied`; amended 2026-12-27 by
  [0087](0087-a-bundle-of-reported-facts-is-one-record.md): a fact with two signatures
- Date: 2026-12-18
- Amends: [0045](0045-query-process-and-explain.md) (the answers' `"role"`
  field becomes `"relation"`, its values `"about"` and `"during"`; a
  cause's positions are its roles),
  [0031](0031-audit-log.md) (what the audit copies of a cause)
- Builds on: [0001](0001-wal-is-the-source-of-truth.md),
  [0002](0002-wal-record-format.md) (an LSN is a byte position),
  [0044](0044-the-check-language-and-the-config-compiler.md) (Decision 5:
  wall-clock ticks, no timers), [0049](0049-decisions-are-facts-in-the-wal.md)
  (a sample and its decisions are one unit; `BACK`),
  [0048](0048-domain-driven-design.md) (lifecycles are state machines)

## Context

gregoreo promises alerting that can be replayed and explained: for any
page sent, an operator or an agent asks "why" and gets an answer made of
facts, each checkable in the log. Today that answer exists for one link
only. A decision entry names the sample that decided it by `BACK`, a u16
distance back from the decision's own LSN to its sample's entry
(`Recorded.cause`), and the audit copies that sample's labels, value and
time beside the decision. Everything after the alert change (a delivery,
an escalation, a page to a person, an acknowledgement) is about to become
a fact in the next branches: `Delivered` through the ingest port, checks
submitted as facts, the on-call model. Each of them has causes, some have
more than one (a page goes to a person because a level was entered *and*
an override was in force), and some are caused by something that did not
happen ("nobody acknowledged within 15 minutes").

Without one rule fixed before those kinds exist, each would name its
causes its own way, and `explain`, the audit, `verify` and the fuzzers
would learn a new shape per kind. The vocabulary already drifts: seven
names speak of causes today. The `Cause` enum (`sample`, `config`,
`series_dropped`) says which kind of record decided an alert transition;
`closed_by` says what closed an episode; the answers' `cause` key carries
those two as words; `Recorded.cause` is the LSN of a decision's sample;
and three types are the audit's readable copies of a cause:
`QuarantineCause` (the sample a check raised on), `DecidingSample` (the
sample that decided a transition) and `DropCause` (the drop that closed
an alert). The answers of the shard explorer also use `"role"` for a fact's
relation to an episode (`"cause"` or `"context"`).

Two facts of the code constrain the choice:

- **One writer, applying facts in LSN order, deterministically.** `ingest`
  applies one fact at a time, and `apply` is the same code live and on
  replay. An effect is therefore produced during the application of
  exactly one fact.
- **Not everything a reader would cite has an LSN yet.** A config's
  announcement of where a new check's alert stands and a drop's closings
  are decisions derived at their own record's LSN and never written as
  entries. Something with no LSN cannot be named as a cause.

## Options

**How many causes a fact records.**

1. *One cause LSN per fact*, as `BACK` is today. Cannot say "level entered
   and override in force"; the second cause would move into an untyped
   payload field per kind.
2. *A disjunction of conjunctions*: several alternative tuples, each a set
   of facts that together sufficed. This is the shape of why-provenance
   over query results (provenance semirings: a sum for alternative
   derivations, a product for joint use), where one output row really is
   derivable several ways at once. A fact in a log is not that: it was
   written once, while one particular fact was applied. Two sufficient
   causes never fire together; the first applied produces the effect, and
   the second finds the machine already moved (preemption). Recording the
   alternative states something that did not happen; replay must
   enumerate every sufficient set in a canonical order forever, which is a
   far larger determinism surface than "which fact was I applying"; an
   answer reads "because A, or else because B", which nobody can act on;
   and the wire gains two count fields to fuzz for a case no kind has.
3. *One cause per fact, from a closed list of signatures per kind*: a sum
   type, not a disjunction. A kind may have several possible cause shapes;
   each fact carries exactly one, the one that obtained. This is Mackie's
   INUS reading (the recorded tuple is the one sufficient set that
   obtained) and Halpern and Pearl's token-level actual cause. The code
   already has the pattern: the `Cause` enum and `closed_by` are signature
   tags without the LSNs.

**How the positions of a cause are named.** A name per position on the
wire (bytes on every fact, one more thing to canonicalise); or a position
whose meaning a per-kind table fixes. W3C PROV-DM qualifies a usage by a
role the same way, and Temporal's workflow history gives each event type
fixed, named pointer attributes.

**How a non-occurrence is a cause.** A timer fact ("timer set", "timer
fired"), which ADR 0044 Decision 5 already rejected because a timer is
state outside the log; or two positive facts bounding an interval, with
the absence a claim over it.

## Decision

Decided: facts form a directed acyclic graph by their causes, under the
following rules.

### 1. Everything in the WAL is a fact, identified by its LSN

A sample, a decision entry, a `ConfigApplied`, a `RetentionForced`: each
is a fact, and its identity is its LSN, a byte position in the log
(ADR 0002). Each entry of a group-committed record has its own LSN, its
entry's offset; `BACK` relies on that. An LSN is never reused and survives
compaction: a `.col` keeps its entries' LSNs. Retention ends its
*resolvability* in the WAL, not its meaning.

### 2. A fact names what caused it: one signature, one ordered tuple

A fact kind declares a closed list of cause **signatures**. A fact carries
one signature tag and one ordered tuple of 0..n LSNs, the arity fixed by
the tag. No disjunction (option 2 above): one writer applies facts one at
a time, so an effect has exactly one moment of creation, and the fact
records the cause that fired. No sets, no optional or repeated positions.

A fact whose signature is empty is a **root**. Which kinds are roots is
not a closed list; a sample is one, and each kind declares its own
signatures, empty ones included.

### 3. A derived fact's tuple is a trigger plus context; a reported fact's is context only

A fact is either derived or reported (Decision 8), and the two shapes
differ in their first role:

- A **derived** fact is decided by an aggregate while it applies another
  fact. Its tuple is a **trigger**, then context. The trigger is the fact
  whose application produced the effect, always in the same record as
  the effect (a sample and its decisions are one unit, ADR 0049; a tick
  and the escalations it decides are one unit likewise). So today's
  `BACK`, u16, *is* the trigger, unchanged.
- A **reported** fact is one a client reports through the ingest port. It has no
  trigger: it is itself the fact being applied, and nothing in its record
  produced it. Its signature has context roles only (`Delivered`: the
  notification it delivered).
- The **context** is the earlier facts, known when the fact was decided or
  reported, that put the aggregate in the state from which the effect could
  happen (the notification an escalation awaited, the override in force,
  the notification a delivery reports).

A signature table says, per tag, whether its first role is a trigger;
for a reported kind none is. Because context LSNs are already in the log
when the aggregate decides, they are part of the decided event and so of
what replay compares.

### 4. Roles: positions on the wire, names everywhere else

On the wire a **role** is its position in the tuple. In code each kind
has one signature table, `(tag, [(role name, required kind)])`, and the
signature sits on the state machine's transition row: a row is
`(from, to, signature)`. The encoder, the decoder, the refusal tests,
`explain` and the glossary all read that table. Answers use role names,
never indexes.

The word for a position is "role". The explorer answers' existing
`"role"` field (ADR 0045: `"cause"` or `"context"`, why a fact joined an
episode) would otherwise collide with it, and its two values with
*cause* and *context*. Decided: the field becomes `"relation"`, its
value `"cause"` becomes `"about"` (the fact is about this alert: it
names it, or ends a problem that named it) and `"context"` becomes
`"during"` (it happened while the alert was open and is about none). A
relation is a property of the pair (fact, episode), not of a fact: the
same HA leader change is `"during"` for every episode open at the time.
It exists only in an episode's fact list, the read model the timeline,
the debugger and the lanes render, and never in the WAL or the audit.
The rename of the field and its values is applied together, when those
answers next change. The seven
current names become one vocabulary, all code names kept: a fact's
**cause** is its signature and roles; the `Cause` enum and `closed_by`
are signature tags; `Recorded.cause` and `BACK` are the trigger;
`QuarantineCause`, `DecidingSample` and `DropCause` are the audit's
readable copies of a cited fact (Decision 9).

Decided: in answers the `cause` key is an object that is exactly a
fact's cause, `signature` (the tag) and `roles`, a list in the
signature's order (the trigger first, where the fact is derived), each
item a role name and an LSN (plus a reader's `beyond_retention`
annotation, below). There is no second key for the LSNs, so
one name means one thing everywhere. A sample's closing of an episode
reads:

```json
{
  "cause": {
    "signature": "sample",
    "roles": [
      {
        "role": "sample",
        "lsn": 1000
      }
    ]
  }
}
```

Today the answers' `cause` key is a string, the signature tag; that
string is the code name until those answers next change, together with
the relation's rename (below) and the cause words of the glossary. The
page still reads "closed by <signature>", from `cause.signature`.

### 5. What is not a cause

- **Evidence.** A debounced decision has one trigger, the sample that
  completed the window; the window (`SINCE`, `COUNT`) describes the
  earlier samples, which are evidence a reader fetches as a range, never N
  cause LSNs.
- **The definition in force.** A check, a schedule, an escalation policy
  is a standing condition, named by identity in the payload
  (`check@version`), not an occurrence.
- **Actors.** Who acknowledged, which process reported: payload.

A context role is added only when the effect would not have happened
without that fact, the fact is an occurrence, and the payload with the
trigger does not already identify it. Earlier transitions of the same
machine are not cited by a generic "previous event" pointer.

### 6. Non-occurrence has no LSN

"No acknowledgement within 15 minutes" is caused by two positive facts:
trigger, a wall-clock tick (the first whose time made the deadline pass);
context, "awaited since" (the notification). The absence is a **derived
claim** over the interval between them, checkable from the audit, because
acknowledgements are audited. There are no timer facts. Ticks are data
events (`DATA_EVENTS`), not audited (at one per 10 s per tenant they would
be 8640 entries a day that explain nothing alone); the effect's audit
entry carries the tick's copy, its time T. A role is named after the fact
in it, not after the conclusion drawn from it: `awaited_since`, not
`elapsed_without_ack`.

The graph of what happened answers "why not" only where the non-action was
itself recorded. Why-not and suppression facts (a notification suppressed
by a silence) get their own ADR with the on-call model.

### 7. The invariant, at three levels

Every cause LSN is smaller than the effect's and names a fact of the kind
its role requires; otherwise the fact is refused, and a refusal changes
nothing.

1. **Entry alone** (what a `.col` item or one decoded entry can check):
   the tag is known for this kind; the arity matches; every reference is a
   distance back of at least 1; no trailing bytes. For a derived fact,
   every context reference lies further back than the trigger. For a
   reported fact there is no trigger, and every reference must lie
   before the effect's own record, since nothing in its record caused it.
2. **Record**: a derived fact's trigger lands on an entry of the
   required kind in the same unit (`CanonicalOrder` holds this today). A
   reported fact has no record-level check.
3. **Log**: each context reference lands on the start of an entry of the
   required kind: by construction at the write (the LSN comes from the
   aggregate's state), by the decision ledger on replay, and by
   `gregoreo verify` over the retained span.

A reference is a distance back, never 0, so a forward or self reference,
and with it a cycle, cannot be written: acyclicity is unrepresentable to
break, not a check to forget. A cause below the retention floor is
"beyond retention", not corruption, and `verify` says which of the two it
found.

### 8. Derived causes are recomputed; reported causes are validated

- A **derived** fact is decided by an aggregate while applying its trigger
  (a phase change, an escalation). Replay recomputes its whole cause and
  the ledger compares it. For that, `apply` receives each fact with its
  LSN, the aggregate's state holds the LSNs it will cite, and so snapshots
  carry them (a snapshot format change for each kind that needs it).
- A **reported** fact is admitted through the ingest port with no
  trigger and context the reporter claims (`Delivered` naming its
  notification, an acknowledgement naming its alert). Replay cannot
  recompute a claim; `ingest` validates it at admission and replay
  validates it again. A claim may name only a fact the aggregate still
  holds open (a pending notification, an open escalation), which keeps
  the check O(1) and inside the static state bound.

Nothing outside the WAL is a cause: what another process knows becomes
citable when `ingest` admits it as a fact. External identifiers (a
webhook's message id) are payload.

### 9. The audit: one hop of readable copy

The audit entry holds the cause as references (tag, then source LSNs).
For each role whose kind the audit does not hold (samples, ticks) it also
holds a standalone readable copy of the cited fact: labels, time and value
for a sample, T for a tick. A role whose kind is audited needs no copy:
the audit is never deleted, so the reference resolves inside it. One hop
only, so an entry's size never depends on the depth of its history. This
is what the audit does today, generalised: `DecidingSample` copies the
sample that decided a transition, `QuarantineCause` the sample a check
raised on, `DropCause` the drop that closed an alert.

### 10. Derived decisions without an entry become entries

A config's announcements and a drop's closings become WAL entries in the
branch that submits checks as facts, each with its trigger (the
`ConfigApplied` or the `SeriesDropped`) and its signature tag, before the
first fact that cites one. Until then nothing may cite them.

### 11. Encoding principles

The byte widths are fixed with the first kind that has context; the
principles are fixed now, because the fuzzers and refusal tests are
written against them:

- `BACK` (u16) stays the trigger's encoding.
- Context: a fixed u64 distance back per role, 8 bytes each. Readable and
  fuzzable in the reference (ADR 0022). u32 is not enough: at 25 MB/s of
  WAL, 4 GiB is under three minutes, shorter than any escalation timeout.
  A varint would save 3 to 4 bytes per role on facts that come a handful
  per page, not per sample, and would add non-minimal encodings to refuse
  and overflows to fuzz; it is considered only after a measurement of
  bytes per escalation.
- Signature tags have explicit codes (one u8), never an enum's order.
- No count fields: the tag fixes the arity, so "count disagrees with tag"
  cannot be written.

### 12. Tests every new fact kind must have

1. **Signature refusals** at the decoder and the encoder, for each
   signature and role: distance 0; a reference into the middle of an
   entry; the right LSN of the wrong kind; two roles swapped; one role too
   few and one too many; an unknown tag; context not older than the
   trigger. Each refused, the medium byte for byte as it was, and the
   encoder raising for the same input.
2. **A biased fuzz of the cause decoder**: real entries with their cause
   fields mutated, mixed with random bytes; whatever decodes encodes back
   to the same bytes; `event()` counts show every refusal branch and every
   signature reached.
3. **Replay reproduces the cause.** Live, full replay and snapshot plus
   suffix give the same bytes, causes included; a permanent mutant-style
   test where the aggregate cites another fact of the right kind (the
   previous delivery instead of this one) ends in a decision mismatch.
4. **A counterfactual scenario per role**: the same history without that
   one cited fact (for an absence, with the missing fact inserted into the
   interval) produces no effect. This shows the recorded cause is a cause,
   not a bystander of the right kind.
5. **A time-lapse across compaction and retention**: the cited facts'
   segment is compacted, then deleted by retention; the entry read alone
   still names its cause; `explain` gives the same answer from the audit's
   copy, marked beyond retention; `verify` reports no damage; the audit is
   byte-identical to the one written before the deletion.

Crash sweeps over the new fact's write and the edge-by-edge equivalence
test (now asserting each edge's signature) apply as they already do.

### An answer, for illustration

How `explain` shows an escalation's cause (names illustrative until the
kind exists; `tick` is the trigger, the first role, because an
escalation is derived):

```json
{
  "lsn": 9120,
  "fact": "escalated",
  "cause": {
    "signature": "timeout",
    "roles": [
      {
        "role": "tick",
        "lsn": 9104
      },
      {
        "role": "awaited_since",
        "lsn": 5388,
        "beyond_retention": true
      }
    ]
  },
  "claims": [
    {
      "derived": true,
      "claim": "no acknowledgement between LSN 5388 and LSN 9104"
    }
  ]
}
```

A role item may carry `"beyond_retention": true`, present only when
true: a read-model annotation that the reader adds when it resolves the
LSN and finds it below the retention floor. The audit's entry, or its
copy for a kind the audit does not hold (a sample, a tick), then stands
in for the fact; an audited kind such as a notification resolves to its
own audit entry. It is not part of the cause recorded in the WAL, and it
cannot be left to the cited fact's own answer, because a fact below the
retention floor has none.

"Why" walks trigger and context back to roots; the depth is bounded by
the model (page, escalation, delivery, alert change, phase change,
sample). "What did this cause" needs a reverse index, derived in `query`
from the audit and never stored (ADR 0018).

## Consequences

- One shape of cause for every fact kind: `explain`, the audit, `verify`
  and the fuzzers learn it once. A new kind adds rows to its signature
  table, not a new encoding.
- Nothing changes in the code today. `BACK`, `Recorded.cause`, the
  `Cause` enum, `closed_by`, `QuarantineCause`, `DecidingSample` and
  `DropCause` keep their names and bytes; the glossary states which
  part of a cause each one is. When the explorer's answers next change,
  three renames land together: the `cause` string becomes the `cause`
  object, the `"role"` field becomes `"relation"` with the values
  `"about"` and `"during"`, and the cause words follow the glossary.
- Each kind with context changes the snapshot format (its state holds the
  LSNs it will cite), and the full-replay versus snapshot machine compares
  causes too.
- Config announcements and drop closings must become entries before any
  fact cites them, which the checks-as-facts branch does.
- The graph alone does not answer "why not": suppression needs facts of
  its own, decided in a later ADR with the on-call model.
- Context costs 8 bytes per role. If measurement shows that matters, a
  varint is a new codec version, not a change to these rules.
- Cost if wrong: if a kind turns out to need alternative causes at once,
  this ADR is superseded for it; the signature table would then gain a
  second tuple, and every answer would have to show both.

## Amended 2026-12-25: the delivery facts carry no cause yet

`Delivered` now names each notification, and the LSN in that name is the fact that decided it
(ADR [0082](0082-delivered-names-its-notifications.md)). That is the reference section 8 means,
but as payload: it has no signature and no role. The causes of `Delivered`, `DeliveryFailed` and
`DeliveryRestored` wait until config announcements and drop closings are entries of their own.
Until then the LSN of a config or of a drop stands for each notification it decided, and a role
that requires a decision would find a config there.

`DeliveryRestored` is caused by the `Delivered` before it, but it is an append of its own, not
part of that record. A crash between the two leaves the problem open until the next delivery, or
until a start that owes nothing.

## Amended 2026-12-26: the first role, and no `ConfigApplied`

`CheckRemoved` is the first fact with a context role: `defined`, the `CheckDefined` it ends (ADR
[0086](0086-a-checks-removal-is-a-fact-that-cites-its-definition.md)). It is a distance back in a
`u64` on the wire and an LSN in `Recorded.context`.

There is no `ConfigApplied` (ADR
[0026](0026-config-from-the-repo-identity-and-config-applied.md)). What the text above says of it
holds for the two facts in its place. No definition announces an alert (ADR
[0089](0089-checks-come-only-through-the-port-and-judge-from-their-definition-on.md)), so `Cause` has
no value for one. The trigger of a closing, once it is an entry, is the `CheckDefined` or the
`CheckRemoved`. It is no entry yet: it stays derived at the LSN of that
fact, so a role that requires a decision would find a definition or a removal there.

## Amended 2026-12-27: a second signature of one fact

`CheckDefined` is the first kind with two signatures: `reported`, with no role, for a name that has
no definition, and `replacing`, with the role `replaced`, the `CheckDefined` in force (ADR
[0087](0087-a-bundle-of-reported-facts-is-one-record.md)). Its distance, as a removal's, counts back
from the fact's own first byte.
