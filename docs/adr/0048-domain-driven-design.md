# 48. Domain-driven design: one language, a pure domain, facts as events

- Status: Accepted; amended by [0065](0065-one-directory-per-process.md) (one directory per process,
  held by an architecture test), [0066](0066-names-in-the-code-are-the-glossarys-terms.md)
  (a glossary header's code name is the identifier); amended 2026-12-20
  (the phase enum is `SeriesPhase`)
- Date: 2026-12-14
- Records: the practice the code has followed since ADR 0001; it adds no new
  mechanism

## Context

gregoreo's model has many terms that are easy to blur: a sample, a fact, a
decision, an episode, a check's identity, a dead check, data time against
wall time. Each one appears in several places at once: the code, the ADRs,
the docs, the HTTP answers, the page, and later the Rust port and the MCP
tools. When two of those places name one idea differently, or one name means
two ideas, a reader explains an alert wrongly. Explaining alerts is the
product.

The code already follows domain-driven design:
- `gregoreo/domain/` holds the model and imports nothing from outside it;
- `gregoreo/application/` coordinates it;
- `gregoreo/infrastructure/` holds files, codecs and HTTP;
- `docs/event-storming.md` draws the model with the code's names;
- `docs/glossary.md` defines the terms.

None of this was written down as a rule, so a new contributor or agent could
break it without noticing.

## Options

1. **Leave it implicit.** The code shows the pattern. Cost: drift, the first
   time someone adds a domain type in `infrastructure/` or a second name for
   an existing term.
2. **A full tactical DDD framework** (repositories, factories, domain
   services as classes for each concept). Cost: ceremony that the
   event-sourced core does not need. A store of facts with deterministic
   `apply` has no need for a repository per aggregate.
3. **Write down the practice the code already follows**, as rules a
   reviewer can check.

## Decision

Decided: option 3.

- **One language.** A domain term has one name, used the same way in the
  code, docs, ADRs, HTTP answers, the page and commits. `docs/glossary.md`
  holds it, with the exact code name. A new term, or a changed meaning,
  updates the glossary in the same change. Synonyms are not allowed: when a
  better name is found, the old one is renamed everywhere.
- **Facts are domain events.** Past tense (`SampleAppended`,
  `CheckQuarantined`), immutable (`frozen=True` dataclasses), defined in the
  domain, and written to the WAL. A new domain event is audited (ADR 0031).
- **Aggregates decide, `apply` changes state.** An aggregate (for example
  `SeriesRegistry`, a check) decides which events a command produces
  (`record`). Its state changes only in `apply`, and `apply` is the same
  code live and at recovery (ADR 0001, ADR 0042). `apply` is deterministic
  and free of side effects.
- **Lifecycles are explicit finite state machines.** Anything with a
  lifecycle is modelled as an explicit state machine, not as a set of
  booleans and timestamps: a check's series (`ThresholdPhase`, now
  `SeriesPhase`: amended 2026-12-20, below; OK, PENDING,
  FIRING, RESOLVING; ADR 0005, ADR 0043), delivery (a two-state machine, ADR
  0038), and later alerts with escalation, silences, quarantine and re-arm.
  The states are an `Enum`; the allowed transitions are written in one place;
  each transition is caused by a fact and, when others must see it, emits a
  fact. A transition that is not allowed is refused, never ignored. Every
  machine is drawn (a marble diagram in `docs/checks.md`, or a state diagram)
  and tested by an equivalence state machine against a model, edge by edge.
  Why: with flags, the states that cannot exist (FIRING and resolved at
  once) can be represented, and nothing names the edges a reader asks about
  ("why did it fire?" is "which fact took this edge?"). A machine makes every
  edge a fact, so it can be explained, audited and replayed.
- **Policies** ("whenever this fact, then that command") and **read models**
  (projections, `ShardView`) are derived from facts and never are the
  truth. They can be rebuilt from the log.
- **A pure domain.** `gregoreo/domain/` imports only the standard library and
  itself: no I/O, no clock, no threads (for checks: ADR 0044, Decision 8).
  `gregoreo/application/` never imports `gregoreo/infrastructure/`.
  Infrastructure adapts protocols and files to the domain, through ports in
  the hexagonal sense: one inbound port for `ingest` (ADR 0044, Decision 7)
  and output adapters (ADR 0032).
- **Event storming is the map.** A change to the domain (a new event,
  command, policy, aggregate or read model) updates `docs/event-storming.md`
  in the same change, with the code's names. Planned parts are drawn
  dashed.
- **Processes as bounded contexts.** `ingest` (deciding), `query`
  (explaining), `compact` and the planned `deliver` each keep their own model
  and data structures. They share only the facts' language and formats
  (ADR 0032). A read side never reaches into the write side's memory.

## Consequences

- Reviews can check these rules mechanically: an import outside the
  domain, a new event without an audit encoding or an event-storming sticky,
  a term missing from the glossary, a lifecycle kept in flags.
- An architecture test for the import rule is planned. Today
  `tests/test_check_purity.py` enforces it only for `gregoreo/domain/checks/`.
- The Rust port inherits the same language, so the differential tests
  compare the same named facts.
- The cost is discipline in every change: the glossary and the event storm
  are part of the change, not something done later.

## Amended 2026-12-20: the phase enum is `SeriesPhase`

The Decision names the states of a check's series `ThresholdPhase`. Since
there is one kind of check and it has no type name (ADR 0043, ADR 0066),
the enum is `SeriesPhase` (renamed by ADR 0064 and ADR 0066;
`gregoreo/facts/domain/checks/phases.py`), with the same states, lowercase in the data: `ok`, `pending`, `firing`,
`resolving`. The fact that records a change of it is `SeriesPhaseChanged`.
The glossary's entry is "Series phase". Nothing in the decision changes;
only the name.
