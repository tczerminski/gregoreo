# 63. On-call lines: several people on call at once, one person per line

- Status: Accepted (direction; not implemented yet); amended 2026-12-23 by
  [0076](0076-the-gates-run-in-parallel.md): the planned tests hold 100%
  branch coverage without the fuzz tests, which run beside them;
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`
- Date: 2026-12-18
- Amends: [0059](0059-notification-adapters-on-call-and-escalations.md)
  (what a schedule is, what an acknowledgement ends, which schedule
  states are refused and which are problems)

## Context

ADR 0059 models schedules on PagerDuty: layers that combine into one
final timeline, one person on call at a time. A UI prototype ran on
data shaped like the real thing: several rotations, overrides, and
escalation levels that point at schedules. Three gaps in that model
showed:

- A team often needs **more than one person on call at the same
  moment**, for example an application engineer and an SRE. PagerDuty
  covers this with two schedules and an escalation level that targets
  both. The team, though, thinks of it as one rota.
- Layers cannot simply all count at once. A follow-the-sun night layer
  works because it **covers** the weekly layer below it. If every layer
  were on call, the day person would be woken at night too.
- In the prototype, a moment with nobody on call, or one person on call
  twice, passed in silence. Each is an alert that reaches nobody, or
  reaches someone twice.

## Options

1. **One person per schedule; teams use several schedules (PagerDuty).**
   Familiar. But one rota is split into several objects, and "who is on
   call now" needs a join.
2. **All layers of a schedule on call at once.** Simple, but it loses
   the covering that makes follow-the-sun work.
3. **Lines (chosen).** A schedule has one or more lines. Every line is
   on call at the same time. Inside a line, layers keep their precedence
   and overrides apply as in ADR 0059.

## Decision

Decided: option 3.

- **A schedule is a list of lines.** A line is one parallel on-call
  slot. It is a stack of layers with precedence (a higher layer covers
  the lower ones where it has someone), plus that line's own overrides.
  An override replaces one person, in one line, for a span.
- **The on-call set at an instant is one person per line.** A level
  that targets a schedule pages everyone in that set.
- **A schedule with one line never names it.** A line's name appears
  only when a schedule has two or more lines.
- **One acknowledgement ends the escalation of the whole alert.** The
  others it paged are shown who acknowledged, and when. Per-line
  acknowledgement is not modelled: when lines are really different
  teams, they belong to different escalation policies.
- **Invariants, each guarded where a decision is made:**
  - *One person is in at most one line at any instant.* The schedule
    refuses an override that would break this. The refusal is a fact,
    and nothing else changes.
  - *Every line has someone at every instant.* This can break with no
    command at all, for example when a rotation has a hole or an
    override ends. Nothing can be refused, so it is a **problem**
    instead: detected ahead from the schedule (within a horizon,
    proposed 7 days), shown at `/status`, and recorded as a fact.
- **The escalation flow is drawn as levels with arrows.** Each arrow is
  labelled with its timeout. A repeat is an arrow from the last level
  back to level 1, labelled with its count. "stop" ends after the last
  level.
- **Views are read-only, modelled on PagerDuty and incident.io:**
  - *on call now*: one row per line;
  - a timeline, a month calendar and a week view, with lanes grouped by
    line under a combined "on call" row. In the month view, a line's
    layers and overrides are collapsed by default.

### Built in a pure domain, tested like the rest (ADR 0048, ADR 0024)

- **A pure core.** The schedule (its lines, layers and overrides) and
  the escalation of an alert are aggregates in `gregoreo/domain/`. They
  use the standard library only: no I/O, no clock, no threads. An
  instant comes only from facts: wall-clock ticks reported by `deliver`
  (ADR 0059). A command is decided by the aggregate, which records
  facts; state changes only in `apply`, the same code live and at
  recovery. `deliver` reaches people through its port; adapters stay
  outside the core.
- **Explicit state machines.** An override, an escalation and an
  acknowledgement each have their states as an `Enum`, their allowed
  transitions in one place, every other transition refused, a diagram,
  and an equivalence test edge by edge.
- **SQLite-style tests:**
  - an *equivalence machine* drives schedules through random commands
    (layers, overrides, ticks, acknowledgements). After every step it
    checks the on-call set against a model, and checks that live equals
    a fold of the same facts at a restart;
  - a *differential test* compares the on-call set with a naive
    reference that walks a schedule minute by minute, across handovers,
    midnight, zone changes and overlapping overrides;
  - *refusal tests*: a refused override, such as one person in two
    lines or an override in the past, changes nothing, byte for byte;
  - *property tests* of the invariants: at most one line per person at
    every instant, and an uncovered line is reported for exactly the
    instants it has nobody;
  - *time-lapse scenarios* where the mechanisms meet over time:
    - a follow-the-sun night covering a weekly layer;
    - an override that expires and leaves a hole, reported ahead;
    - an escalation that repeats and is acknowledged mid-repeat;
  - *crash sweeps* over every new fact's write, and *fuzzing* of every
    new decoder;
  - 100% branch coverage with and without the fuzz tests.
- **Tests by a separate author** (ADR 0047). Before any test, the pages
  start from a prototype on target data (ADR 0062).

## Consequences

- The schedule aggregate (ADR 0048) owns the lines, their layers and
  overrides, and the two invariants. Refusing an override is a
  decision with a fact. An uncovered line is a problem fact, alongside
  delivery failing and quarantine.
- Paging fans out to the whole on-call set. A delivery is recorded per
  person (ADR 0017), so "who was paged" lists each one with their
  outcome.
- The facts ADR 0059 left unnamed gain three: an override refused, a
  line uncovered (a problem), and an acknowledgement that names who
  acknowledged. Each is named when it is built.
- Nothing here is built. The direction was checked against a prototype
  only.
