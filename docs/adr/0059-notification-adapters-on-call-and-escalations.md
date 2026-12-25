# 59. Notification adapters, on-call schedules, overrides and escalations

- Status: Accepted (direction; not implemented yet); amended by [0063](0063-on-call-lines-and-their-invariants.md) (lines, invariants, acknowledgement); amended by [0065](0065-one-directory-per-process.md) (adapters at `gregoreo/deliver/adapters/<name>/`; `deliver` exists, with a journal); amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): `ingest` has no notifier
- Date: 2026-12-17
- Builds on: [0032](0032-serve-and-query-are-separate-processes.md)
  (`deliver` is its own process and owns delivery; adapter dependencies
  stay apart), [0044](0044-the-check-language-and-the-config-compiler.md)
  (escalation is a check over delivery facts, timed by wall-clock ticks),
  [0017](0017-delivered-is-a-domain-event.md) (who was told is a domain
  fact), [0006](0006-at-least-once-delivery.md) (at least once),
  [0048](0048-domain-driven-design.md) (lifecycles are explicit finite
  state machines)
- Related: [0020](0020-sharding-kubernetes-native-operator.md) (the
  `gregoreo` output adapter that reports to an aggregating shard is one
  of these adapters)

## Context

gregoreo decides alerts in the write path and records them as facts
(ADR 0001, ADR 0028). Getting an alert to a person is still outside it:
`ingest`'s notifier today is `Refusing` (ADR 0039), and nothing sends
mail, posts to a chat or pages anyone. Without that, gregoreo can only
feed other tools. A team that wants to drop Prometheus, Alertmanager and
PagerDuty for one system needs three things it does not have:

- **notification adapters**, to reach people where they are;
- **on-call schedules and overrides**, to know who that person is right
  now;
- **escalation policies**, to reach the next person when the first does
  not answer.

These are also where the existing tools explain least. "Who was paged,
and why that person?" has an answer only in the paging tool's own
history, which no rule engine can replay. In gregoreo the answer can be
a fold over the log, if schedules, overrides and escalations are facts
like every other.

## Options

1. **Stay a source for other tools.** Send to Alertmanager, PagerDuty or
   Opsgenie only, and leave people, schedules and escalation to them.
   Least work. But "who was paged and why" is then split between two
   systems, the second of which cannot be replayed, and gregoreo never
   replaces the stack it is measured against.
2. **Schedules and escalations as a separate mechanism inside
   `deliver`**, with timers and their own state, the usual alert-manager
   design. Familiar, but escalation decided by a timer is not in the log,
   so it cannot be replayed, backtested or explained (ADR 0044,
   "Decision 5").
3. **Notification adapters behind `deliver`'s delivery port, and
   schedules, overrides and escalations as explicit state machines whose
   every transition is a fact (chosen).** More model to build, but one
   log answers every question about a page, and the adapters for
   PagerDuty and Opsgenie keep option 1 open for teams that keep them.

## Decision

Decided: option 3.

### Notification adapters

- **Output adapters behind the delivery port**, which `deliver` owns
  (ADR 0032). The first ones: email over SMTP, a generic webhook, Slack,
  and PagerDuty and Opsgenie, the last two so that gregoreo can run
  beside a team's existing paging tool.
- **Each lives in `gregoreo/adapters/notifier/<name>/`**, is an optional
  extra (`gregoreo[<name>]`), and is imported lazily, only when the
  config names it. The core stays standard library only; an adapter that
  needs a library brings it in its own extra.
- **They come after `deliver` moves into its own process**, because they
  plug into its port. Until then there is no port for them to sit
  behind.
- Delivery stays at least once (ADR 0006): an adapter may send twice,
  and receivers deduplicate by the notification's key.

### On-call: schedules, overrides, escalation policies

- **Schedules** in layers: each layer a rotation of people with its own
  hand-off times; the layers combine into the final timeline, and the
  final timeline answers who is on call now.
- **Overrides** laid on top of a schedule: "this person instead, from
  then until then". An override is a fact.
- **Escalation policies**: levels, each with its targets and a timeout;
  an alert that nobody acknowledges within a level's timeout goes to the
  next level. Acknowledge and resolve end it.
- **Each lifecycle is an explicit finite state machine** (ADR 0048): the
  states are an `Enum`, the allowed transitions sit in one place, a
  transition that is not allowed is refused, and each machine has a
  diagram and an equivalence test. Never booleans and timestamps.
- **Each transition is a fact in the WAL.** So "who was paged, and why"
  is a fold over the log. Who was on call at a past instant is the same
  fold, stopped at that instant's LSN: the schedule, every override
  then in force, and nothing written after.
- **Definitions come from config; actions are facts.** A CRD (ADR
  0020), like a config repository (ADR 0026), is only the source of a
  definition: a schedule or an escalation policy. Applying it becomes a
  config fact in the WAL, from whose LSN it holds. Runtime actions (an
  override, an acknowledgement) are facts submitted through the ingest
  port (ADR 0044, "Decision 7"), never edits of a definition.
- **The UI is modelled on PagerDuty and incident.io**: layers, the final
  timeline, overrides drawn on top, and who is on call now at the top
  of the page.

### Escalation timeouts come from wall-clock ticks

An escalation timeout is about how much time has passed for people,
which data time does not measure (ADR 0005). It is decided by the
wall-clock tick facts that `deliver` reports (ADR 0044, "Decision 5"),
never by a timer. A check sees a tick's time only as the content of a
fact, so an escalation replays and backtests like any decision, and its
precision is one tick interval.

### Order

After the watermark and the wall-clock tick facts, and merged with the
escalation operators of the check language: escalation is a check over
delivery facts (ADR 0044, "Decision 2"), so the policy's levels and
timeouts are expressed through those operators, not beside them.

### Why these are v1 blockers

Without them gregoreo can only send into other tools. With them it can
replace the whole Prometheus, Alertmanager and PagerDuty stack, which
is the comparison gregoreo is built to win (ADR 0014: stack against
stack).

## Consequences

- `deliver` grows from sending into a bounded context of its own:
  adapters, schedules, overrides and escalation policies, each with its
  facts and its machine. The facts are audited by default (ADR 0031).
- New facts, planned and not yet named: an override, a schedule's
  change, an escalation's transitions, an acknowledgement. Each gets its
  name, its schema and its place in the glossary when it is built.
  Acknowledgements are the kind of submission ADR 0044 "Decision 7"
  already lists as later.
- The core's dependency rule holds: an adapter's libraries stay in its
  extra, and the core never imports an adapter (a test of that is
  planned, as AGENTS.md says).
- Who is on call is answered from the log at any LSN, so the explorer
  and the MCP server can show it for the moment an alert fired, not only
  now.
- Nothing here is built: no adapter, no schedule, no escalation.
  `deliver` itself is not yet a process.

## Amended 2026-12-25: `ingest` has no notifier

"`ingest`'s notifier today is `Refusing`" no longer holds: `ingest` sends nothing (ADR
[0032](0032-serve-and-query-are-separate-processes.md)). The adapters are `deliver`'s, as decided here.
