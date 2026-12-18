# 63. On-call lines: several people on call at once, one person per line

- Status: Accepted (direction; not implemented yet)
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
