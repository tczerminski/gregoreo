# The gregoreo check language

## Abstract

This document is the standard of gregoreo's check language: the language in
which an alerting check is written, validated, identified and evaluated.

A check is a tree of operators over the events of one shard's write-ahead
log, ending in one condition and the series phase machine. The
document defines the data and time model the language rests on, the
canonical JSON form of a check and how it is hashed into the check's
identity, every operator (its semantics on arrival and on time advance, its
state bound and its evidence), the condition and the series phase machine, the
limits and the cost model, the diagnostics of validation, and the
floating-point rules that make two implementations decide the same bits.

The document is also the input to the tests of every implementation of it:
its diagrams, trees, refusals and state tables are conformance cases with
stable ids (Section 18).

## Status of This Memo

**Draft.** Nothing here is implemented except the series phase machine of Section
10 without `direction` (the `threshold` check type, `Check`), and the
canonical bytes and their validator for a definition without a tree
(Section 7.5). The
registry of Section 17 says what is implemented and what is planned.

The normative text binds two implementations: the Python reference and the
Rust port. Where they differ, the Python reference is wrong or this
document is; nothing is "implementation-defined". A behaviour this
document does not determine is a defect of the document: it is raised and
written here before either implementation relies on it.

Appendix A lists what was chosen while writing. Its first part, A.1 to
A.5, is **decided** (2026-12-16): those sections are settled. Its second
part, A.6 onward, is proposals awaiting confirmation. Each proposal is
written as normative in the body, so that the document reads as one
language; changing one changes the sections that appendix names.

## Table of Contents

1. [Introduction](#1-introduction)
2. [Conventions](#2-conventions)
3. [Terminology](#3-terminology)
4. [Data model](#4-data-model)
5. [Time model](#5-time-model)
6. [Evaluation model](#6-evaluation-model)
7. [The expression tree and its canonical form](#7-the-expression-tree-and-its-canonical-form)
8. [Matchers](#8-matchers)
9. [Operators](#9-operators)
10. [The condition and the series phase machine](#10-the-condition-and-the-series-phase-machine)
11. [Identity and versioning](#11-identity-and-versioning)
12. [Limits and the cost model](#12-limits-and-the-cost-model)
13. [Errors and diagnostics](#13-errors-and-diagnostics)
14. [Determinism and floating point](#14-determinism-and-floating-point)
15. [Security considerations](#15-security-considerations)
16. [Operational considerations](#16-operational-considerations)
17. [Operator registry](#17-operator-registry)
18. [Conformance](#18-conformance)
19. [Examples](#19-examples)
20. [Models beyond the registry (informative)](#20-models-beyond-the-registry-informative)
21. [The template layer (informative)](#21-the-template-layer-informative)

- [Appendix A: Open issues](#appendix-a-open-issues)
- [Appendix B: Rationale](#appendix-b-rationale)

## 1. Introduction

gregoreo is a time-series database that runs alerting checks in the write
path. The write-ahead log (WAL) is the only source of truth, and every
alert can be replayed and explained from it.

The language follows from that model; it is not PromQL (Appendix B.1).
PromQL lives only in the `query` process. The design rules, each from a
property of the model:

- A check is evaluated **as each event arrives**, so the language says what
  an arriving event does, and what the passing of time does.
- A check is a **pure function**, `(state, event) -> (state, decisions)`.
  It has no wall clock, no randomness and no I/O. Its time comes only from
  facts in the log (Section 5).
- A check's input is **any event of the log**, not only samples: decisions
  of other checks and delivery facts too (Section 9.12, 9.13).
- A check **never crosses a shard**. Within one shard the log gives a
  total order of events, and that order is what makes every join
  deterministic (Section 6.1).
- There is **one check type**. A check is a tree of operators ending in one
  condition and the series phase machine with its debounce (Section
  10). New expressiveness comes from operators, never from a new check
  type.
- The **canonical form is a JSON expression tree** (Section 7). It is what
  is hashed and versioned. A text syntax may come later as sugar; every
  syntax compiles to the tree, so there is never a second semantics.
- Every operator declares three things: its **data-time semantics**, its
  **state bound** per key, and its **evidence** shape (Section 9.1).

## 2. Conventions

### 2.1. Requirement words

The key words "MUST", "MUST NOT", "REQUIRED", "SHALL", "SHALL NOT",
"SHOULD", "SHOULD NOT", "RECOMMENDED", "NOT RECOMMENDED", "MAY", and
"OPTIONAL" in this document are to be interpreted as described in BCP 14
(RFC 2119, RFC 8174) when, and only when, they appear in all capitals.

A section or paragraph marked "(informative)" states no requirement.

### 2.2. Notation

- **JSON** is as in RFC 8259. JSON in this document is pretty-printed for
  the reader; the canonical bytes of a definition are defined in Section
  7.4 and are never pretty.
- **JSON Pointer** is as in RFC 6901. A pointer into a definition names a
  node or a parameter, for example `/input/window/samples`.
- **ABNF** is as in RFC 5234, with its core rules (`ALPHA`, `DIGIT`, `SP`,
  `DQUOTE`, `HEXDIG`, `LF`).
- **Times and durations** are whole milliseconds, as signed 64-bit
  integers. In a conformance case a time is written in seconds (Section
  18.3).
- **Values** are IEEE 754 binary64 numbers ("floats"). `fl(e)` is the
  expression `e` rounded once to the nearest float, ties to even.
- A **case id** names a conformance case: a block of this document that
  is a test (Section 18).

### 2.3. Diagrams

A diagram never says more than the text beside it. Three kinds are used:

- **marble diagrams**: one column per event of the log, in log order, with
  the input rows above and the expected rows below (Section 18.3);
- **step tables**: one row per event, with an operator's state before and
  after it and what it emitted (Section 18.4);
- **Mermaid** state diagrams, flowcharts and sequence diagrams, and small
  ASCII plots. These are informative pictures of the normative text.

## 3. Terminology

The terms are those of `docs/glossary.md`. The name in `code` is the name
the code uses, or "planned" when no code has it yet. A term is used in one
sense only.

| Term | Code name | Meaning here |
|---|---|---|
| shard | (a data directory and its config) | One log, one config. The unit a check lives in and never leaves. |
| WAL, log | `LogReader`; `LogWriter` in `ingest` | The shard's write-ahead log: the only source of truth. |
| LSN | `lsn` | An event's position in the log. The total order of Section 6.1. |
| event | `DomainEvent` | A record of the log: a sample, or a fact. |
| fact | `DomainEvent` | A domain event that is not a raw sample. |
| sample | `Sample`, `SampleAppended` | A timestamp and a value of one series. |
| series | `SeriesId`, `SeriesDefined` | A set of labels and its samples. |
| labels | `Labels` | A series' name/value pairs, `__name__` included, sorted. |
| check | `DecidingProjection`, `Check` | A definition that decides: this document's subject. |
| check type | `"type"` | There is one: `threshold`. |
| definition | `definition()` | The canonical expression tree of a check (Section 7). |
| identity | `Check.identity` | `name@version`: the name and a hash of the definition. |
| evaluation-semantics number | `EVALUATION_SEMANTICS` | The number in a definition that changes when what is decided changes (Section 11.3). |
| operator | planned | One node of the tree (Section 9). |
| expression tree | planned | The operators of one check, as nested JSON objects. |
| stream | planned | What an operator produces: updates per key, in time order (Section 4.5). |
| key | planned | What tells the parts of a stream apart: a series, or the values of named labels. |
| update | planned | One element of a stream: a key, a time and a value or `none`. |
| no value | planned (`none`) | An update saying a key has no value now (Section 4.6). |
| contribution | planned | A series' latest value inside an aggregate (Section 9.3). |
| window | planned; `Window` for the debounce | The points an operator keeps per key: a count of samples or a duration. |
| clock | planned (`"clock"` in evidence) | Which time a stream runs on: `data` or `wall` (Section 5.1). |
| data time | (sample timestamps) | Time as the samples' timestamps say. |
| shard time | planned | How far a shard's clock has reached, by facts only (Section 5.3). |
| watermark | planned | The fact that advances a shard's data time. |
| wall-clock tick | planned (`WallClockTicked`) | The fact, reported by `deliver`, that advances a shard's wall time. |
| condition | (`threshold`), `direction` planned | The comparison of the tree's value with the threshold. |
| series phase machine | `SeriesPhaseMachine`, `SeriesPhase`, `TRANSITIONS` | OK, PENDING, FIRING, RESOLVING per key (Section 10). |
| debounce | `Debounce`, `Samples`, `Duration` | How long the condition must hold: a count or a duration. |
| decision | `SeriesPhaseChanged`, `AlertChanged` | What a check decides at an event; a fact in the log. |
| alert | `Alert` | What a check tells the world: one per check, or one per `independent_by` group. |
| evidence | `query/application/evidence.py` | What explains a decision, in the explain format. |
| quarantine | `CheckQuarantined` | A check taken out of evaluation by a fact. |
| replay | `LogReader.replay` | Reading the log again and deciding again. |
| config compiler | planned | The library and process that turn config and templates into definitions (Section 13). |
| source form | planned | What the compiler's front end hands on: a JSON text whose value is a definition, in any spelling (Section 7.6). |
| canonical validator | `check_of`, for a definition without a tree | The part of `ingest` that accepts or refuses bytes claiming to be canonical (Section 7.5). |
| diagnostic | planned | One finding of validation (Section 13). |
| operator registry | planned | The table of operators, their versions and status (Section 17). |
| conformance case | planned | One testable block of this document, with an id (Section 18). |

## 4. Data model

### 4.1. Shard

A shard is one log and one config. A definition belongs to exactly one
shard. No operator, matcher, key or reference can name another shard,
and an implementation MUST NOT offer a way to.

### 4.2. Labels and series

A series is identified by its labels: a set of name/value pairs with
unique names, one of which is `__name__`. Values are non-empty; a label
with an empty value does not exist. Names and values are compared as
sequences of Unicode code points, with no normalization.

Limits decided at the gate (Section 12.1): a series has at most 30 labels,
`__name__` counted, and a name used by a check is at most 255 UTF-8 bytes.

Label names follow one rule about who owns them:

- a label gregoreo defines and keeps in the data is named `gregoreo_*`;
- a label that is never stored is named `__x__` (for example
  `__replica__`);
- `__name__` and every other name belong to Prometheus or to the sender.

Consequences for the language:

- A label the language itself adds to stored data MUST be named
  `gregoreo_*`. This version of the language adds none.
- A matcher, a `by`, an `on` or an `independent_by` MUST NOT name a label
  of the form `__x__` other than `__name__`: such a label is never stored,
  so the name could never match (GRG0206, GRG0205).
- A `gregoreo_*` label is stored, and MAY be named anywhere a label is.

### 4.3. Samples

A sample is a pair `(timestamp, value)` of one series: the timestamp a
whole number of milliseconds, the value a float. A sample whose value is
NaN is no sample: `select` drops it (Section 9.2), so it reaches no
operator. Positive and negative infinity are values.

### 4.4. Events

An event is one entry of the shard's log. Every event has an LSN, and
each kind of event has a defined time and a clock (Section 5.2). The
events an operator of this version reads:

| Event | Read by |
|---|---|
| a sample (`SampleAppended`) | `select` |
| a series dropped (`SeriesDropped`) | every operator, as the end of a key (Section 6.6) |
| a watermark (planned) | every operator on the `data` clock, as time advance |
| a `WallClockTicked` (planned) | every operator on the `wall` clock, as time advance |
| a decision (`AlertChanged`) | `decision` |
| a delivery (`Delivered`), an acknowledgement (planned) | `delivery` |

Problems (`CheckQuarantined`, `DeliveryFailed`, `DeliveryRestored`),
`CheckDefined`, `CheckRemoved` and the phase facts (`SeriesPhaseChanged`) have a defined
time (Section 5.2) and are valid inputs of a later operator; this version
registers no operator over them (Appendix A.11).

The schema of an event a check reads is a versioned public contract: a
change of it is a change of the operators that read it (Section 11.3).

### 4.5. Streams

Every operator produces a **stream**. A stream has:

- a **key schema**: either `series` (a key is one series, with all its
  labels) or a sorted list of label names (a key is one value per name; a
  label the series lacks has the value `""`);
- a **clock**: `data` or `wall` (Section 5.1);
- its **updates**: `(key, time, value)`, where `value` is a float or
  `none`.

A key's **current value** is the value of its latest update; a key with no
update yet has none. Within one key, the times of a stream's updates never
decrease (Section 5.4).

**The order of keys.** Keys have one total order, used wherever this
document says "in ascending order of key". A key's **label list** is the
JSON list of its `[name, value]` pairs in ascending order of name: for a
`series` key, every label of the series; for a key of a list schema, one
pair per name of the schema, the value `""` included. Two keys are
compared by the canonical bytes of their label lists (Section 7.4), byte
by byte as unsigned bytes, a shorter list of bytes that is a prefix of the
other first. For example `[["__name__","a"],["x","1"]]` comes before
`[["__name__","a"],["y","1"]]`.

There is one kind of stream. There are no scalars, no vectors with a
timestamp of evaluation, and no ranges as values: a window is an
operator's state, never a value passed between operators.

### 4.6. No value

`none` says "this key has no value now". It is not zero, it is not NaN and
it is not an alert. It arises where a value does not exist:

- a side of a join is missing (Section 9.5);
- an aggregate has lost its last contribution to staleness (Section 9.3);
- a window holds too few points (Sections 9.4, 9.6);
- an arithmetic result is NaN (Section 14.3).

The rules for `none`, the same everywhere:

1. An operator with one input that receives `none` for a key emits `none`
   for that key and changes none of its state. The aggregations (Section
   9.3) and `absent` (Section 9.10) say what they do instead.
2. `none` reaching the condition does nothing: it neither counts in a
   debounce window nor breaks one, and it changes no phase (Section 10.4).
3. Silence is not `none`. A key that receives nothing emits nothing.
   Turning silence into a value is the job of `absent` alone.

A consequence, deliberate: a key that is FIRING and then has no value stays
FIRING. Nobody knows what the value did. An author who wants silence to
resolve or to fire writes that with `absent`.

## 5. Time model

### 5.1. Two clocks, both made of facts

A check reads no clock. Every time it sees is the content of a fact in the
log. There are two clocks, and they measure different things:

| Clock | Measures | Moved by | Used for |
|---|---|---|---|
| `data` | how much data has arrived | sample timestamps and the watermark | everything over samples |
| `wall` | how much time has passed for people | `WallClockTicked` facts reported by `deliver` | escalation over delivery facts |

The wall clock may decide only **which facts are written to the log**: a
sample admitted at the gate, a series dropped by retention, a tick. No
decision computed from the log reads a clock. An implementation of an
operator MUST NOT read the wall clock, a monotonic clock, a random source,
the environment, a file or the network.

### 5.2. The time of each event

Each event has one time and one clock, taken from its content:

| Event | Time | Clock |
|---|---|---|
| sample | the sample's timestamp | `data` |
| watermark | the `T` it states | `data` |
| `WallClockTicked` | the `T` it states | `wall` |
| decision (`SeriesPhaseChanged`, `AlertChanged`) | Section 5.6 | the clock of the deciding check's stream |
| delivery (`Delivered`) | each delivery's `at` | `wall` |
| acknowledgement (planned) | its `at` | `wall` |
| problem (`CheckQuarantined`, `DeliveryFailed`, `DeliveryRestored`) | its `at` | `wall` |
| `CheckDefined`, `CheckRemoved`, `SeriesDropped` | its `at` | `wall` |

The time of a fact with an `at` is wall time. It is never the time of
anything on the `data` clock (Sections 5.4 and 5.6).

### 5.3. Shard time

A shard has one **shard time** per clock. Both start undefined and move
only when a fact moves them:

- **Data.** A watermark fact `W(T)` says "the shard's data time has
  reached `T`". The shard's data time becomes `max(previous, T)`. A sample
  does not move shard time, whatever its timestamp.
- **Wall.** A fact `WallClockTicked(T)` says "the wall clock read `T`". The
  shard's wall time becomes `max(previous, T)`.

The first watermark of a shard is a rise, from undefined to its `T`; so
is the first tick. A fact that does not raise shard time is still an
event of the log, and advances nothing.

**Time advance** is the event "shard time on clock `c` rose to `T`". It
is delivered to every operator whose stream runs on `c` (Section 6.3). It
is the only way a check learns that time passed with no data. Because it is
a fact in the log, a replay sees time advance at exactly the records where
the live run did.

Who writes a watermark, and when, is outside this document (Appendix A.9).
This document requires only that it is a fact in the shard's log.

### 5.4. Time within a stream

Within one key, the times of a stream never decrease. Every update an
operator emits for a key carries

    time = max(time of the key's previous update, time of the cause)

where the time of the cause is:

| The cause | Its time |
|---|---|
| an update of an input, or a fact a leaf reads (a sample, a decision, a delivery fact) | that update's or that fact's time |
| a time advance | the `T` that shard time rose to |
| a fact that is not on the stream (a series dropped, the check defined or removed) | the shard time on the stream's clock; where that is still undefined, the term is left out, and the time is that of the key's previous update |

The third row is the principle of Section 5.1: the wall clock decided
that the fact was written, and nothing more. The `at` of a
`SeriesDropped` or a `CheckDefined` is wall time and MUST NOT become the
time of an update on the `data` clock: every later update of that key
would be stuck at a wall-clock reading, and a debounce would be measured
across two clocks.

Where the rule changes something:

- **An aggregation or a join** combines several inputs under one key, so
  a contribution with an older timestamp never moves the key's time back.
  The real timestamps of the contributions are not hidden: the evidence
  lists each one (Section 9.3).
- **`decision` and `delivery`** read facts about an alert. An alert is a
  group of keys, and the times of different keys are not ordered against
  each other; a sample may also carry a time below the watermark. So an
  `AlertChanged` can be older than the one before it, and a `Delivered`
  older than the last tick (Sections 9.12, 9.13).
- **A dropped series** changes an aggregate at a wall-clock fact
  (Section 9.3).

An operator with one input and the keys of that input (`increase`,
`absent` and the like) is handed times that already never decrease. For
it the maximum changes nothing, and it keeps no time for the rule.

### 5.5. Durations and windows

Every duration of the language is measured on the clock of the stream it
applies to, between the times of updates or against shard time. A
duration is never measured against a clock reading.

A **window** has two forms, the same two a debounce has:

| Form | Canonical JSON | Holds |
|---|---|---|
| a count of samples | `{"samples": n}` | the key's last `n` points |
| a duration | `{"ms": d, "max_samples": n}` | the key's points no older than `d` before the newest, at most `n` of them |

Rules, for a window of key `k` when a point `(t, v)` arrives:

1. The point is appended.
2. Count form: while the window holds more than `n` points, the oldest is
   removed.
3. Duration form: while the oldest point's time is less than `t - d`, it
   is removed. A point exactly `d` old stays. Then, while the window holds
   more than `max_samples` points, the oldest is removed, and the output
   computed from this window carries `"truncated": true` in its evidence.

A window is evicted only on arrival, never on time advance. `max_samples`
is REQUIRED in the duration form: it is what makes the state bound known
at load (Section 12.2, Appendix A.8).

Where an operator needs "a window of at least `m` samples", that is
`samples >= m` in the count form and `max_samples >= m` in the duration
form (GRG0203, at that member).

A `none` is not a point: it enters no window.

### 5.6. The time of a decision

A decision is made by the series phase machine of a check (Section 10), whose
stream runs on one clock. The decision's time is on that clock:

- **Caused by an update of its stream** (a sample, a time advance, a
  decision or a delivery it reads, a contribution that left with a
  dropped series): the time of that update, which Section 5.4 stamped.
- **Caused by a fact that is not on its stream and that updates
  nothing** (the end of a key, the check defined or removed): the
  time Section 5.4 gives such a fact, the greater of the time of the
  key's previous update and the shard time on the stream's clock, where
  that is defined. A decision about no single key (the closing of a
  removed check) takes the greatest such time over the check's keys.

So no decision on the `data` clock ever carries a wall-clock `at`.

**The time of an `AlertChanged`** is the time of the key's decision that
caused it. The times of one alert's changes are therefore those of
different keys, and MAY go back from one change to the next; the
operators that read them stamp their updates by Section 5.4, so the
streams made from them never do. The case `decision-late-sample`
(Section 9.12) shows it.

## 6. Evaluation model

### 6.1. The total order

The events of one shard are totally ordered by LSN. An implementation
MUST evaluate them in that order, one at a time. Everything a check
decides is a function of the definition, the check's state and the events
in that order; nothing else is an input.

This order is what makes a join deterministic: "which side arrived first"
always has one answer, the same live and on replay.

### 6.2. The check contract

A check is a pure function:

    (state, event) -> (state, decisions)

- Its whole input is in the log; its whole output is its state and its
  decisions.
- Given the same definition, the same state and the same event, every
  conforming implementation MUST produce the same state and the same
  decisions, bit for bit (Section 14).
- A decision is a fact, recorded in the log together with the event that
  caused it.

### 6.3. One event through one check

A check processes one event as an ordered list of **steps**:

1. **The time-advance step**, when the event raises shard time on the
   clock of the check's stream (Section 5.3).
2. **One arrival step for each fact the check reads at this event**, in
   this order: the event itself, when a leaf of the tree reads it (a
   sample, a delivery fact, the end of a key); then each decision that a
   check it depends on made at this event, and each first evaluation of
   a group by such a check (Section 9.11), in the order they happened
   (Section 6.4).

Most events give a check one step or none. A step is one pass over the
tree, **leaves first**: a node is evaluated after all its inputs. In one
step:

- a node applies its "on time advance" rule (in the time-advance step
  only), then its "on arrival" rule to the updates its inputs emitted in
  this step, or to the fact of this step when it is a leaf;
- a node emits **at most one update per key**: when both rules produce
  one for the same key, the later replaces the earlier;
- then the condition and the series phase machine take the root's updates of
  this step, in ascending order of key (Section 4.5).

So a key can receive two updates at one event only in two steps, and
then it receives both, in order: nothing is merged across steps, and no
transition is lost. The case `decision-resolves-at-watermark` (Section
9.12) shows a key that fires in the time-advance step and resolves in
the arrival step of the same event.

The end of a key (Section 6.6) is processed in the arrival step of the
fact that ended it.

### 6.4. Checks that read other checks

A check that contains a `decision`, a `delivery`, an `all_firing` or an
`any_firing` operator **depends on**
the check that operator names. The dependencies of a shard's checks form
the **check graph**.

- The check graph MUST be a directed acyclic graph. A config whose graph
  has a cycle, a check that reads itself included, MUST be refused at load
  (GRG0402).
- For each event, the checks are evaluated in **topological order**: a
  check is evaluated after every check it depends on. Among checks with no
  order between them, the order is ascending by name (code points).
- A check finishes all its steps for an event before any check that
  reads it begins.
- A decision that a check makes at an event is delivered to the checks
  that read it **at the same event**, before the next event of the log is
  evaluated: each is one arrival step of the reader (Section 6.3), in the
  order the decisions were made. Its time is that of Section 5.6. The
  first evaluation of a group (Section 9.11) is delivered the same way.

The case `decision-topological` in Section 9.12 shows this order event by
event.

### 6.5. Batches

`ingest` writes events in batches. A batch is an implementation's unit of
writing, not a unit of the language:

- The decisions of a batch MUST be the same as those of evaluating its
  events one at a time in log order, each through all checks in
  topological order.
- Where a batch begins and ends MUST NOT change any decision or any state.

An implementation MAY evaluate a batch check by check (all events through
the first check, then all events with its decisions through the next)
because the graph is acyclic, as long as the result is the same.

```mermaid
sequenceDiagram
  participant W as WAL (one batch)
  participant A as cpu_hot
  participant B as cpu_hot_long
  W->>A: sample a, t=0, 0.95
  A->>B: AlertChanged OK to FIRING, t=0
  Note over B: PENDING, window opens at t=0
  W->>A: sample a, t=15, 0.95
  Note over A,B: no decision, nothing delivered
  W->>B: watermark t=15 (time advance)
  Note over B: still PENDING, 15 s of 30 s
  W->>A: sample a, t=30, 0.95
  W->>B: watermark t=30 (time advance)
  Note over B: FIRED, 30 s after the window opened
```

### 6.6. The end of a key

A key ends when nothing can ever update it again:

- a `series` key ends when its series is dropped (`SeriesDropped`);
- a key of an aggregation ends when the last series that ever contributed
  to it is dropped (Section 9.3);
- a key of a join ends when it has ended on both sides (Section 9.5);
- a key of any other operator ends when its input's key ends.

An operator forgets a key's state when the key ends, and passes the end
on. At the series phase machine, the end of a key that is not OK is the DROPPED
edge (Section 10.5).

The end of an input key that does not end the output key is an update,
not an end: an aggregation that loses one of several contributions
emits its new aggregate (Section 9.3), and a join that loses one side
emits `none` (Section 9.5). Its time is that of Section 5.4.

A key of `decision`, `delivery`, `all_firing` or `any_firing` does not
end while the check that reads it lives (Appendix A.11).

### 6.7. Definition, state and replay

- A check takes effect from the LSN of the fact that defines it, and
  judges what comes after: no event before that fact is given to it. A
  replay begins it at the same record.
- It starts from each operator's initial state. Its definition decides
  nothing and is not announced: an alert opens at the first event after
  it at which the condition and the debounce say so.
- **Open:** an operator with a long window begins empty at each new
  definition, so until the window has passed once its value is that of a
  part of it.
- **Open:** `delivery` learns of a delivery only from a `Delivered` after
  its check's definition. So an escalation that is changed while the
  alert it watches stands delivered stays silent until that alert opens
  again.
- **Open:** `absent` knows only the keys that reported since its check's
  definition. So a check changed while a key is silent, its alert open,
  says nothing of that key until it reports and stops again.
- From then on the state is part of a snapshot. A start takes it from
  there, so it does not begin a check anew.
- A check that names another knows nothing of what that check decided or
  evaluated before its own definition. A group gets its state at the
  named check's next evaluation of it, by the rule of Section 9.11, and
  that state is then the alert's, FIRING included.
- On replay, an implementation recomputes every decision and compares it
  with the recorded one. A difference **quarantines** the check at that
  event, by a fact. There is no automatic re-arm: a quarantined check
  stays quarantined until its definition is replaced (Section 11.4).

Options for the first rule were to give a new check the retained log, or
the newest sample of each series. The first makes a decision depend on
how much of the log is retained, and the second on what a start still
holds in memory, so a replay could decide otherwise than the live run.

## 7. The expression tree and its canonical form

### 7.1. A definition

A definition is one JSON object:

| Key | Type | Required | Meaning |
|---|---|---|---|
| `type` | string | yes | `"threshold"`, the only check type |
| `semantics` | integer | yes | the evaluation-semantics number of Section 11.3; `1` in this version |
| `name` | string | yes | the check's name, 1 to 255 UTF-8 bytes |
| `input` | node | yes | the expression tree: the stream the condition reads |
| `direction` | string | yes | `"above"` or `"below"` (Section 10.2) |
| `threshold` | float | yes | finite |
| `debounce` | object or null | yes | the wait before firing (Section 10.3) |
| `resolve_debounce` | object or null | yes | the wait before resolving |
| `max_gap` | integer or null | yes | milliseconds, at least 1, or null |
| `independent_by` | list of strings | no | present only when not empty: 1 to 8 label names |

A debounce is `null`, `{"samples": n}` with `1 <= n <= 4294967295`, or
`{"ms": d}` with `1 <= d <= 9223372036854775807`.

An unknown key MUST be refused (GRG0101), at every level of the tree.

<!-- case: tree-cpu-high; requires: canonical-form, select -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage",
        "job": "api"
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": {
      "samples": 3
    },
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "cpu_high@fbf49cfe58221b3e"
}
```

### 7.2. A node

A node is a JSON object with:

- `op`: the operator's name, from the registry (Section 17);
- `version`: the operator's version, an integer (Section 11.3);
- the operator's parameters, each REQUIRED unless its section says
  otherwise;
- its inputs: `input` for an operator with one, or the named inputs its
  section defines (`numerator`, `denominator`).

The nodes of a definition form a tree: every input is written in place,
and no node is shared or referred to by name. A check refers to another
check only through `decision`, `delivery`, `all_firing` and
`any_firing`.

```abnf
definition = object            ; the keys of Section 7.1
node       = object            ; "op", "version", parameters, inputs
window     = samples-window / duration-window
debounce   = "null" / samples-form / ms-form
; samples-window  {"samples": n}
; duration-window {"ms": d, "max_samples": n}
```

### 7.3. Types of parameters

| Type | Canonical JSON | Range |
|---|---|---|
| float | a float token, in the form of Section 7.4 | finite |
| count | an integer token | stated per parameter |
| duration | an integer token, of milliseconds | 1 to 9223372036854775807 |
| label name | a string | 1 to 255 UTF-8 bytes |
| label names | a list of strings, sorted ascending by code points, no duplicates | stated per parameter |
| enum | a string from a stated set | |
| window | an object (Section 5.5) | Section 12.1 |

In the canonical form a duration is always an integer of milliseconds. A
spelling such as `"5m"` belongs to config files; the compiler turns it into
the integer, and it never reaches a definition.

**Number tokens are typed by their spelling.** An **integer token** has
no `.`, `e` or `E`; every other number token is a **float token**.

- A count, a duration, `semantics` and `version` MUST be integer tokens.
  A float token there is the wrong type, whatever its value: `"samples":
  4.0` is refused (GRG0103).
- A float parameter given an integer token has a value (`13` is 13.0),
  so it is not the wrong type; but its bytes are not canonical, and
  `ingest` refuses them (GRG0107, Section 7.5). The compiler, whose
  input is not canonical bytes, writes `13.0` (Section 7.6).

**Negative zero is a spelling too.** A number token is a **negative
zero** when it starts with `-` and every digit before its exponent is
`0`: `-0`, `-0.0`, `-0e5`, `-0.00E-3`. Negative zero is not a value of a
definition. Wherever a number may stand (a float, a count, a duration,
`semantics`, `version`), a negative-zero token is refused with GRG0201,
and with no other diagnostic for that member. The token decides, not
what a parser makes of it: one parser reads `-0` as the integer 0,
another as the float -0.0, and both report GRG0201.

**A token with a digit that is not `0` has a value that is not zero.**
A token such as `1e-999`, whose nearest float is zero, is refused like
one that overflows (GRG0100). So a zero value is always spelled with
zeros, and a negative zero is always seen in the spelling.

### 7.4. Canonical bytes

The **canonical bytes** of a definition are its serialization by these
rules. They are what is hashed (Section 11.1) and what `ingest` accepts.

1. **Objects.** Members are written in ascending order of their keys,
   compared as sequences of Unicode code points. No key appears twice.
   The keys compared are the strings themselves, before rule 3 escapes
   them: `"` (U+0022) comes before `#` (U+0023), though it is written
   `\"`. A key that begins another comes first. U+FFFF comes before
   U+10000: this is the order of the strings' UTF-8 bytes, and not that of
   their UTF-16 code units.
2. **Separators.** `,` between members and elements, `:` between a key
   and its value, and no whitespace anywhere, none before the first byte
   or after the last. An object with no members is `{}`.
3. **Strings.** Keys and values alike, between double quotes, with
   exactly these escapes:
   `\"` and `\\`; `\n`, `\r`, `\t`, `\b`, `\f`; every other code point
   below U+0020, and every code point from U+007F up, as `\uXXXX` with
   four lowercase hexadecimal digits, a code point above U+FFFF as its
   UTF-16 surrogate pair, the high half first: U+007F is `\u007f`,
   U+000B is `\u000b`, U+1F600 is `\ud83d\ude00`. `/` is not escaped, and
   nothing is normalized. The bytes are therefore ASCII. A string is a sequence of Unicode scalar values: a surrogate
   code point on its own, escaped or not, is not a string, and bytes
   that hold one are refused (GRG0100).
4. **Integers.** Decimal digits with no leading zero, `-` before a
   negative one, no fraction and no exponent. Zero is `0`.
5. **Floats.** A float is always written as a float token, `90.0` and
   never `90`. Zero is `0.0`. Any other float is written with `-` first if
   it is negative, then its magnitude, in two steps: which digits, and
   where the point goes.

   **The digits** `d1 d2 ... dk`, with `d1` and `dk` not `0`, stand for
   the value `0.d1...dk x 10^e`. A choice of digits and `e` *reads back*
   when that value, rounded to the nearest float, ties to even, is the
   float. Of all that read back:
   - the fewest digits are taken (the least `k`);
   - of several with as few digits, the one whose value is nearest to the
     float's exact value;
   - of two as near, the one whose last digit `dk` is even.

   | Float | Written | Not |
   |---|---|---|
   | 100/3 | `33.333333333333336` | `33.333333333333333`, as short, reads back, but is less near |
   | 1125899906842624.25 | `1125899906842624.2` | `1125899906842624.3`, as short and as near, but odd |
   | 2^-44 | `5.684341886080802e-14` | `5.684341886080801e-14`, nearer, but reads back as the float before |

   A library's shortest form may choose otherwise among strings of one
   length, so it has to be held to these three.

   **The point.**
   - If `-4 < e <= 16`: positional notation, with at least one digit on
     each side of the point. For `e <= 0`, `0.`, then `-e` zeros, then the
     digits (`0.9`, `0.0001`). For `0 < e < k`, the point after `e` digits
     (`12.5`). For `e >= k`, the digits, `e - k` zeros, then `.0` (`90.0`,
     `1000000000000000.0`).
   - Otherwise: `d1`, then `.d2...dk` only if `k > 1`, then `e`, the sign
     of `e - 1`, always written, and its magnitude in at least two
     digits, padded with one zero if it has one (`1e-05`, `1e+16`,
     `1.5e+16`, `5e-324`). So the exponent form begins at `1e+16`, and
     below `0.0001`.
   - Negative zero is not a value of a definition: its token is refused
     (GRG0201, Section 7.3) before anything is serialized.
6. **`null`** is `null`. Booleans do not occur.
7. **Lists** are written in the order they have. Serialization never
   sorts a list. That a list of label names, or the values of an `in`
   matcher, is in ascending order of code points with no duplicate is a
   rule of validation (GRG0205, GRG0206): an unsorted list is refused,
   not put in order.
8. **One spelling for each thing.** A key with a default is always
   written. `independent_by` is the one exception: it is absent when the
   list would be empty, and an empty list is refused.

For a valid definition these rules give the bytes of
`json.dumps(definition, sort_keys=True, separators=(",", ":"))` in the
Python reference. They differ from it in two places, both refused by
validation before serialization: `json.dumps` writes negative zero as
`-0.0`, and it writes a lone surrogate. An implementation in another
language MUST produce the same bytes; rule 5 in particular is not the
number form of RFC 8785.

The canonical bytes of `tree-cpu-high`, 235 bytes, wrapped here for the
page (the bytes hold no line break and no space):

```text
{"debounce":{"samples":3},"direction":"above","input":{"matcher":
{"__name__":"cpu_usage","job":"api"},"op":"select","version":1},"max_gap":
null,"name":"cpu_high","resolve_debounce":null,"semantics":1,"threshold":
0.9,"type":"threshold"}
```

### 7.5. Validation in two places

A definition is validated by two programs, and each is a target of the
conformance corpus (Section 18.1):

- the **canonical validator**, in `ingest`. Its input is bytes that
  claim to be canonical. It accepts them or refuses them, and changes
  nothing in them;
- the **compiler**. Its input is the source form (Section 7.6). It
  produces canonical bytes, or the diagnostics that refuse the source.

`ingest` accepts only canonical bytes and trusts nothing validated
outside it. The canonical validator works in this order:

1. It reads the bytes. Bytes nested too deep are refused before they are
   parsed (GRG0505, Section 12.1). The bytes MUST be UTF-8 with no byte
   order mark: bytes that are not valid UTF-8, or that start with
   `EF BB BF`, are refused (GRG0100), and so is a text in UTF-16 or
   UTF-32, which is not valid UTF-8 JSON. An implementation MUST NOT let
   a JSON library guess the encoding or skip a mark. Bytes that are not
   JSON are refused (GRG0100); so are a key twice in one object, a lone
   surrogate in a string, and a number token that is too long, or whose
   value is not finite (`NaN`, `Infinity`, or a token that overflows, such as
   `1e999`), or that has a digit other than `0` and the value zero
   (`1e-999`).
2. It validates the value by every rule of this document, with the same
   limits as the compiler (Section 13.4 says in what order, and what one
   failure hides).
3. If the value is valid, it serializes it by Section 7.4 and compares
   the result with the bytes it was given. A difference is refused
   (GRG0107): the bytes were a second spelling of a definition.

**A config** is a list of definitions, submitted and validated together:
the bytes of each, in the list's order. The config is **one input**: the
stages of Section 13.4 run over all of it, so a definition whose bytes
cannot be read is the config's whole answer, and no rule about several
checks (names, references, the graph) is applied to a config of which
one part is unknown.

A refusal writes nothing and changes nothing.

**What is implemented.** `check_of` in
`gregoreo/facts/domain/checks/definition.py` is the canonical validator of
the definition without a tree: `type`, `semantics`, `name`, `matcher`,
`threshold`, `debounce`, `resolve_debounce`, `max_gap`, and `independent_by`
when it is not empty. It works in the order above and holds the limits of
Section 12.1 on the name, `independent_by`, a debounce count, a duration, the
canonical bytes and the nesting. It differs from this document as follows.

It accepts what other sections refuse:

- of a `matcher` it asks only that it is an object whose values are
  strings. So it accepts no members, over 30 members, an empty value
  (`{"job": ""}`) and an empty label name (Sections 4.2, 7.3 and 8);
- it accepts a label that is never stored, such as `__replica__`, in a
  `matcher` and in `independent_by` (Section 4.2).

It goes on accepting these under `semantics` 1, because the log may hold such
a definition. The rules above, once implemented, are asked where a new
definition comes in, or come with a higher `semantics` (ADR 0085).

It refuses the same bytes, for another reason:

- a refusal is an `InvalidDefinition` with a text and no diagnostic code;
- `1e-999`, `-0` and an unsorted `independent_by` are refused in step 3,
  as second spellings, where no rule before it refuses them;
- the length of a number token is not looked at. One of over 32
  characters is still never accepted: no canonical number is that long.

It judges one definition; the rules about several checks are the config
loader's (ADR 0085).

### 7.6. The source form and the compiler

A compiler has two parts. Its **front end** reads config files and
templates, and is outside this document (Section 21): it writes a
duration as an integer, the operator versions, each `check_version`.
What the front end hands on is the **source form** of a definition: any
JSON text (RFC 8259) whose value is a definition, with nothing left
out, in UTF-8 with no byte order mark, as canonical bytes are (Section
7.5; anything else is GRG0100). The part of the compiler this document
specifies, and the corpus tests, starts there; "the compiler" below is
that part.

The compiler **normalizes the spelling** of a source, and nothing else.
Exactly these four things differ between a source and the canonical
bytes made from it:

1. whitespace between tokens, which is dropped;
2. the order of an object's members, which becomes that of rule 1 of
   Section 7.4;
3. the token of a float parameter, which is rewritten by rule 5: `13`,
   `13.00` and `1.3e1` all become `13.0`;
4. the escapes of a string, which become those of rule 3.

The compiler never repairs a value. It does not sort a list, drop a
repeated element, add a missing key, change a type, or turn a negative
zero into a zero. For each of those it reports the diagnostic the
canonical validator reports. A count written as a float token (`4.0`)
is the wrong type in a source as in canonical bytes (GRG0103).

**Agreement.** For every source `S`:

1. The diagnostics of the compiler for `S` are the set the canonical
   validator computes for the bytes of `S` (the same codes, severities
   and pointers) by the stages of Section 13.4, run with two changes:
   the canonical-bytes stage (GRG0107) is left out, since spelling is
   what the compiler is there to change; and the size limit (GRG0504)
   is not measured on `S` in the first stage but, in the place of the
   stage left out, on the canonical bytes the compiler would produce.

   The stages are global, so the two changes also decide which later
   stages run. For bytes that are valid but not canonical the validator
   stops at GRG0107 and reports no warning, while the compiler goes on
   and reports the warnings of the value. For a source too large, as
   it is written or once compiled, the validator stops at the first
   stage, while the compiler goes on to the stages after it and may
   report another definition's error. None of these is a disagreement.
2. When the compiler accepts `S`, the bytes it produces MUST be accepted
   by the canonical validator, with the same warnings.

So the compiler's output is always accepted by `ingest`, and a source
the compiler accepts never becomes a refusal of the validator by being
normalized: what the validator would refuse for its value, the compiler
refuses first, with the same code at the same pointer. A differential
test over a shared corpus holds the two together (Section 18.6).

The cases below are sources (Section 18.5). The first three MUST
compile to the canonical bytes of the tree their comment names; given to
the canonical validator as they are, each is refused (GRG0107).

A space after one colon:

<!-- case: compile-space-after-colon; requires: canonical-form, select; of: tree-cpu-hot -->
```compile
{
  "source": "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"matcher\":{\"__name__\":\"cpu_usage\"},\"op\":\"select\",\"version\":1},\"max_gap\":null,\"name\":\"cpu_hot\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\": 0.9,\"type\":\"threshold\"}"
}
```

A float parameter written as an integer token: `13` becomes `13.0`:

<!-- case: compile-integer-token-for-float; requires: canonical-form, select, sum; of: tree-queue-deep -->
```compile
{
  "source": "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"by\":[\"service\"],\"input\":{\"matcher\":{\"__name__\":\"queue_depth\"},\"op\":\"select\",\"version\":1},\"op\":\"sum\",\"stale_after\":60000,\"version\":1},\"max_gap\":null,\"name\":\"queue_deep\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\":13,\"type\":\"threshold\"}"
}
```

All four at once: whitespace with line breaks and tabs, members out of
order, `9.0e-1` for `0.9`, and an escape (`\u0063`) for a letter that
needs none:

<!-- case: compile-any-spelling; requires: canonical-form, select; of: tree-cpu-hot -->
```compile
{
  "source": "{ \"type\" : \"threshold\", \"semantics\": 1, \"name\": \"\\u0063pu_hot\",\n\t\"input\": {\"version\": 1, \"op\": \"select\", \"matcher\": {\"__name__\": \"cpu_usage\"}},\n\t\"direction\": \"above\", \"threshold\": 9.0e-1,\n\t\"debounce\": null, \"resolve_debounce\": null, \"max_gap\": null }\n"
}
```

A negative zero is not turned into a zero. The compiler refuses it, with
the diagnostic of the canonical validator:

<!-- case: compile-negative-zero-is-not-repaired; requires: canonical-form, select -->
```compile
{
  "source": "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"matcher\":{\"__name__\":\"cpu_usage\"},\"op\":\"select\",\"version\":1},\"max_gap\":null,\"name\":\"cpu_hot\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\":-0,\"type\":\"threshold\"}",
  "code": "GRG0201",
  "pointer": "/threshold"
}
```

A list is not sorted for its author:

<!-- case: compile-unsorted-list-is-not-sorted; requires: canonical-form, select, sum -->
```compile
{
  "source": "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"by\":[\"service\",\"cluster\"],\"input\":{\"matcher\":{\"__name__\":\"queue_depth\"},\"op\":\"select\",\"version\":1},\"op\":\"sum\",\"stale_after\":60000,\"version\":1},\"max_gap\":null,\"name\":\"queue_deep\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\":13.0,\"type\":\"threshold\"}",
  "code": "GRG0205",
  "pointer": "/input/by"
}
```

## 8. Matchers

A matcher selects series by their labels. It is a JSON object from label
name to a condition on that label's value:

| Canonical JSON | Matches a series when |
|---|---|
| `"job": "api"` | the series has the label `job` with exactly the value `api` |
| `"code": {"in": ["500", "502"]}` | the series has the label `code` with one of the listed values |

A series matches when every member of the matcher matches. A series that
lacks a named label does not match.

Rules:

- A matcher MUST have at least one member (GRG0206). Selecting every
  series of a shard is not a check.
- A matcher has at most 30 members, the most labels a series can have.
- An `in` set holds 2 to 64 values, sorted, without duplicates. A set of
  one value has a spelling already, the string (GRG0206).
- A value is a non-empty string: no series has an empty label value.
- **There is no regular expression and no negation.** Every operator
  declares a cost bound (Section 12); a regular expression's cost depends
  on the pattern and the input, and a backtracking engine's bound is
  exponential (Section 15.2). Equality and a set are decided with one hash
  lookup per label.
- A matcher is evaluated once per series, when the series is defined, not
  once per sample.

<!-- case: refuse-matcher-empty; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "everything",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {}
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0206",
  "pointer": "/input/matcher"
}
```

<!-- case: refuse-matcher-never-stored-label; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "by_replica",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage",
        "__replica__": "a"
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0206",
  "pointer": "/input/matcher/__replica__"
}
```

## 9. Operators

### 9.1. What every operator declares

Each operator below is specified under the same headings:

- **Syntax**: the node's canonical JSON.
- **Parameters**: each with its type (Section 7.3) and range.
- **Input and output**: the key schema and clock it needs and produces.
- **On arrival**: what an update of its input does.
- **On time advance**: what a rise of shard time does.
- **State**: the fields it keeps and its **state bound** in cells per key.
  A cell is 8 bytes: one integer or one float (Section 12.2). The field
  names are those the step tables use.
- **Evidence**: what it contributes to an explanation.
- **Errors**: the diagnostics that are its own.
- **Example**: a marble diagram, and a step table where the algorithm is
  incremental.

An operator not specified this way is not part of the language.

#### Evidence

An operator's output is a **derived claim** in the explain format: an
object that says which operator computed what, from which rows. Every
claim is a fact or names one, so a reader can check it.

```json
{
  "derived": true,
  "op": "sum",
  "key": {
    "service": "api"
  },
  "value": 13.5,
  "timestamp": 20000,
  "clock": "data",
  "fact": 4711,
  "inputs": [
    {
      "labels": {
        "__name__": "queue_depth",
        "instance": "1",
        "service": "api"
      },
      "value": 6.0,
      "timestamp": 15000
    },
    {
      "labels": {
        "__name__": "queue_depth",
        "instance": "2",
        "service": "api"
      },
      "value": 7.5,
      "timestamp": 20000
    }
  ],
  "omitted": 0
}
```

- `derived` is always `true` for an operator's claim; `op` names it.
- `key`, `value`, `timestamp` and `clock` are the update it emitted;
  `value` is `null` for `none`, and the strings `"Infinity"` and
  `"-Infinity"` for the infinities.
- `fact` is the LSN of the event that caused the update.
- `inputs` are the rows it rests on: samples (`labels`, `value`,
  `timestamp`), or the derived claims of its inputs. Rows are in ascending
  order of time, then of key (Section 4.5).
- `inputs` holds at most 64 rows. When a claim rests on more, `inputs`
  MUST hold exactly the last 64 of them in that order (the newest), and
  `omitted` MUST be the number left out; otherwise `omitted` is `0`. The
  number is the same in every implementation, so evidence can be
  compared value for value (Section 14.4).
- Each operator adds the members its section names, and no others.

A decision's `inputs` list (the explain format) holds the root's claim.
For a check whose tree is a bare `select`, that claim is the sample row
itself, as before the language.

Evidence is a pure function of the check's state and the event, as
decisions are. It is not hashed, and a change of its shape changes no
identity (Section 11.3).

### 9.2. `select`

Selects series by a matcher: the leaf that reads samples.

**Syntax**

```json
{
  "op": "select",
  "version": 1,
  "matcher": {
    "__name__": "cpu_usage",
    "job": "api"
  }
}
```

**Parameters.** `matcher`: Section 8.

**Input and output.** No input. Output: key schema `series`, clock `data`.

**On arrival.** For a sample `(t, v)` of a matching series: if `v` is NaN,
nothing; otherwise emit `(series, t, v)`.

**On time advance.** Nothing.

**State.** None: 0 cells. Which series match is the series registry's
knowledge, not the check's.

**Evidence.** The sample row: `labels`, `value`, `timestamp`. It is a
fact, not a derived claim.

**Errors.** GRG0206 (Section 8).

**Example.** `tree-cpu-high` (Section 7.1) is a bare `select`; the series phase
machine cases of Section 10 run over one.

### 9.3. The aggregations: `sum`, `count`, `min`, `max`, `avg`

Combine the series of an input into one value per key, **continuously**:
each series contributes its latest value, and the aggregate is recomputed
when a contribution changes. There is no evaluation step and no grid
(Appendix B.2).

**Syntax**

```json
{
  "op": "sum",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "queue_depth"
    }
  },
  "by": [
    "service"
  ],
  "stale_after": 60000
}
```

**Parameters**

| Parameter | Type | Range |
|---|---|---|
| `by` | label names | 0 to 8 names; `[]` is one key for the whole input |
| `stale_after` | duration | on the input's clock |

**Input and output.** Input: any stream whose key schema is `series` or
contains every name of `by` (GRG0301). Output: key schema `by`, the
input's clock. An input key belongs to the output key made of its values
for the names of `by`.

**On arrival** of an update for input key `s`, in output key `K`:

- a value `v` at time `t`: `s`'s contribution becomes `(v, t)`, live;
  emit `K`'s aggregate;
- `none`: if `s` has a live contribution, it stops being live; emit `K`'s
  aggregate. Otherwise nothing.

**On time advance** to `T`: every live contribution `(v, t)` with
`T - t > stale_after` stops being live. For each output key that lost a
contribution, emit its aggregate once. A contribution exactly
`stale_after` old stays.

Staleness is processed only on time advance, never on arrival, so the
moment a series leaves an aggregate is a fact of the log.

**On the end of an input key** `s` (its series is dropped), in output
key `K`: `s`'s contribution is removed, live or not.

- If it was the last contribution `K` held, live or not, `K` ends
  (Section 6.6): nothing is emitted, and the end is passed on.
- Otherwise, if it was live: emit `K`'s aggregate, `none` when no live
  contribution is left. The contribution is listed in `left` with the
  reason `"dropped"`.
- Otherwise nothing: the aggregate does not change.

A dropped series leaves at once; it does not wait to go stale.

**The time of every update** is that of Section 5.4: the greater of
`K`'s previous time and the time of the cause. For a sample that is the
sample's timestamp, for a time advance `T`, and for a drop the shard's
data time, never the drop's wall-clock `at`.

**The aggregate** of `K` over its live contributions `v1 ... vn`:

| Operator | `n = 0` | `n >= 1` |
|---|---|---|
| `sum` | `none` | the exact sum, rounded once (Section 14.2); `none` when a contribution is not finite |
| `count` | `none` | `n` as a float |
| `min` | `none` | the least `vi` |
| `max` | `none` | the greatest `vi` |
| `avg` | `none` | `fl(sum / n)`, `sum` as above; `none` when `sum` is |

`min` and `max` compare as IEEE 754 compares, so `0.0` and `-0.0` are
equal, and an infinity is the least or the greatest. When several
contributions are equal to the extreme, the result is the value of the
one with the earliest time, and among those of the key that comes first
(Section 4.5). That fixes the sign of a zero.

Informative: with contributions `5`, `7.5` and `-1`, `sum` is `11.5`,
`count` `3.0`, `min` `-1.0`, `max` `7.5` and `avg`
`3.8333333333333335`.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `c[s]=v@t` | the contribution of input key `s`; ` stale` after it when not live | 2 per input key |
| `n` | live contributions of the output key | 1 per output key |
| `sum` | the exact sum of the finite live contributions (`sum`, `avg` only); `0` when there are none | 34 per output key |
| `nf` | how many live contributions are not finite (`sum`, `avg` only); left out of a step table when `0` | 1 per output key |
| `t` | the time of the output key's last update | 1 per output key |

State bound: 2 cells per input key, and 37 (`sum`, `avg`) or 2 (`count`,
`min`, `max`) per output key.

A contribution is kept, live or not, until its series is dropped; the
output key ends when its last contribution is removed (Section 6.6).

The work per arrival is O(1) for `sum`, `count` and `avg`: subtract the
old contribution, add the new. For `min` and `max` it is O(log n) in the
contributions of the key, since the extreme may be the one that changed
(Appendix A.15).

**Evidence.** `inputs`: one row per live contribution, each with its own
timestamp, so skew between series is shown, not hidden. Added members:
`non_finite`, how many live contributions are not finite (`sum` and `avg`;
`0` for the others), and `left`, the contributions that stopped being
live at this event, in ascending order of key. A row of `left`, with
`reason` one of `"stale"`, `"none"` or `"dropped"`:

```json
{
  "labels": {
    "__name__": "queue_depth",
    "instance": "1",
    "service": "api"
  },
  "timestamp": 15000,
  "reason": "stale"
}
```

**Errors.** GRG0301: `by` names a label the input's key lacks. GRG0205:
`by` is not sorted, has a duplicate, more than 8 names, or a never-stored
label.

**Example.** A queue depth summed by service, stale after 60 s. The tree:

<!-- case: tree-queue-deep; requires: canonical-form, select, sum -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "queue_deep",
    "input": {
      "op": "sum",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "queue_depth"
        }
      },
      "by": [
        "service"
      ],
      "stale_after": 60000
    },
    "direction": "above",
    "threshold": 13.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "queue_deep@74b480986df0d016"
}
```

Two instances of one service. Each sample replaces its series'
contribution. The watermark at `t=80` finds `a` silent for 65 s and
removes it; at `t=81` it finds `b` silent for 61 s, and the sum has no
value. `a` then returns.

<!-- case: sum-replace-and-stale; requires: canonical-form, select, sum; of: tree-queue-deep -->
```marble-planned
def a:   __name__=queue_depth service=api instance=1
def b:   __name__=queue_depth service=api instance=2
t:       0   5   15  20    80   81    85
series:  a   b   a   b     WM   WM    a
value:   5   7   6   7.5   .    .     4
out:     5   12  13  13.5  7.5  none  4
phase:   OK  OK  OK  FIRE  OK   OK    OK
notify:  .   .   .   ●     ○    .     .
```

The same events, as the state of the `sum` node:

<!-- case: sum-replace-and-stale-steps; trace: sum-replace-and-stale; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | `a` = 5 at 0 | - | c[a]=5@0, n=1, sum=5, t=0 | 5 |
| 2 | `b` = 7 at 5 | c[a]=5@0, n=1, sum=5, t=0 | c[a]=5@0, c[b]=7@5, n=2, sum=12, t=5 | 12 |
| 3 | `a` = 6 at 15: subtract 5, add 6 | c[a]=5@0, c[b]=7@5, n=2, sum=12, t=5 | c[a]=6@15, c[b]=7@5, n=2, sum=13, t=15 | 13 |
| 4 | `b` = 7.5 at 20: subtract 7, add 7.5 | c[a]=6@15, c[b]=7@5, n=2, sum=13, t=15 | c[a]=6@15, c[b]=7.5@20, n=2, sum=13.5, t=20 | 13.5 |
| 5 | watermark 80: `a` is 65 s old, `b` 60 s | c[a]=6@15, c[b]=7.5@20, n=2, sum=13.5, t=20 | c[a]=6@15 stale, c[b]=7.5@20, n=1, sum=7.5, t=80 | 7.5 |
| 6 | watermark 81: `b` is 61 s old | c[a]=6@15 stale, c[b]=7.5@20, n=1, sum=7.5, t=80 | c[a]=6@15 stale, c[b]=7.5@20 stale, n=0, sum=0, t=81 | none |
| 7 | `a` = 4 at 85 | c[a]=6@15 stale, c[b]=7.5@20 stale, n=0, sum=0, t=81 | c[a]=4@85, c[b]=7.5@20 stale, n=1, sum=4, t=85 | 4 |

At column 5, `b` is exactly 60 s old and stays: staleness needs more than
`stale_after`. At column 6 the phase is unchanged by `none`; it was
already OK.

**A dropped series.** `a` is dropped while both contributions are live.
The drop is written at wall time 5000 s; the shard's data time is 30 s,
from the watermark, and the key's previous update was at 20 s. `a`
leaves at once, the sum is `b`'s 7.5, and the update's time is
`max(20, 30) = 30` s. The alert resolves at 30 s, and the 5000 appears
nowhere on the data clock.

<!-- case: sum-dropped-contribution; requires: canonical-form, select, sum; of: tree-queue-deep -->
```marble-planned
def a:   __name__=queue_depth service=api instance=1
def b:   __name__=queue_depth service=api instance=2
t:       0   5   15  20    30    5000
series:  a   b   a   b     WM    drop(a)
value:   5   7   6   7.5   .     .
out:     5   12  13  13.5  .     7.5
phase:   OK  OK  OK  FIRE  FIRE  OK
notify:  .   .   .   ●     .     ○
at:      .   .   .   20    .     30
```

<!-- case: sum-dropped-contribution-steps; trace: sum-dropped-contribution; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | `a` = 5 at 0 | - | c[a]=5@0, n=1, sum=5, t=0 | 5 |
| 2 | `b` = 7 at 5 | c[a]=5@0, n=1, sum=5, t=0 | c[a]=5@0, c[b]=7@5, n=2, sum=12, t=5 | 12 |
| 3 | `a` = 6 at 15: subtract 5, add 6 | c[a]=5@0, c[b]=7@5, n=2, sum=12, t=5 | c[a]=6@15, c[b]=7@5, n=2, sum=13, t=15 | 13 |
| 4 | `b` = 7.5 at 20: subtract 7, add 7.5 | c[a]=6@15, c[b]=7@5, n=2, sum=13, t=15 | c[a]=6@15, c[b]=7.5@20, n=2, sum=13.5, t=20 | 13.5 |
| 5 | watermark 30: `a` is 15 s old, `b` 10 s | c[a]=6@15, c[b]=7.5@20, n=2, sum=13.5, t=20 | c[a]=6@15, c[b]=7.5@20, n=2, sum=13.5, t=20 | . |
| 6 | `a` dropped: subtract 6; time `max(20, 30)` | c[a]=6@15, c[b]=7.5@20, n=2, sum=13.5, t=20 | c[b]=7.5@20, n=1, sum=7.5, t=30 | 7.5 |

Had `b` been dropped too, the key would have ended, and the series phase
machine would have closed it by the DROPPED edge (Section 10.5).

### 9.4. `increase` and `rate`

How much a counter grew over a window, with counter resets; `rate` is
that growth per second.

**Syntax**

```json
{
  "op": "increase",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "http_requests_total"
    }
  },
  "window": {
    "samples": 4
  }
}
```

**Parameters.** `window`: a window (Section 5.5), of at least 2 samples.

**Input and output.** Input: any stream. Output: the input's key schema
and clock.

**On arrival** of a value: the point enters the key's window. With points
`p0 ... pk` in the window, oldest first:

- `k = 0` (one point): emit `none`.
- Otherwise, the step from each point to the next is

      step(i) = fl(v(i) - v(i-1))   when v(i) >= v(i-1)
      step(i) = v(i)                when v(i) <  v(i-1)   (a reset)

  A counter that went down restarted from zero, so the whole of `v(i)` is
  growth. `increase` is the exact sum of `step(1) ... step(k)`, rounded
  once (Section 14.2).
- If any point of the window, or any step, is not finite: emit `none`.
  An infinite counter value says nothing about growth, and it stops
  being in the way when it leaves the window.
- `rate` is `fl(increase / seconds)` with
  `seconds = fl(float(t(k) - t(0)) / 1000.0)`: the difference of the
  times as an integer, converted once, then divided. When `increase` is
  `none`, or `t(k) = t(0)`, it emits `none`.

There is no extrapolation to the window's edges: the result is what the
points in the window show, over the time they span.

On `none`: emit `none`; the window is unchanged (Section 4.6).

**On time advance.** Nothing.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `w=[v@t ...]` | the window's points, oldest first | 2 per point |

State bound: `2 * N` cells per key, where `N` is `samples` or
`max_samples`.

**Evidence.** `inputs`: the window's first and last point. Added members:
`points` (how many the window holds), `resets` (how many steps were
resets), `non_finite` (how many points or steps are not finite), `window`
(the parameter), `truncated` (Section 5.5).

**Errors.** GRG0203: a window of fewer than 2 samples (Section 5.5), or
over the limit.
GRG0601 (warning): the input is an aggregation; a reset of one series is
invisible in a sum, so take `increase` of each series and aggregate the
results.

**Example.** A counter that resets between the second and third sample:

<!-- case: tree-requests-burst; requires: canonical-form, select, increase -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "requests_burst",
    "input": {
      "op": "increase",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "http_requests_total"
        }
      },
      "window": {
        "samples": 4
      }
    },
    "direction": "above",
    "threshold": 20.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "requests_burst@9f0ef82e8b11a710"
}
```

<!-- case: increase-counter-reset; requires: canonical-form, select, increase; of: tree-requests-burst -->
```marble-planned
def a:   __name__=http_requests_total instance=1
t:       0     15   30  45    60
series:  a     a    a   a     a
value:   100   110  5   12    20
out:     none  10   15  22    20
phase:   OK    OK   OK  FIRE  OK
notify:  .     .    .   ●     ○
```

<!-- case: increase-counter-reset-steps; trace: increase-counter-reset; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | `a` = 100 at 0: one point | - | w=[100@0] | none |
| 2 | `a` = 110 at 15: step 10 | w=[100@0] | w=[100@0 110@15] | 10 |
| 3 | `a` = 5 at 30: 5 < 110, a reset, step 5 | w=[100@0 110@15] | w=[100@0 110@15 5@30] | 15 |
| 4 | `a` = 12 at 45: step 7 | w=[100@0 110@15 5@30] | w=[100@0 110@15 5@30 12@45] | 22 |
| 5 | `a` = 20 at 60: step 8; 100@0 leaves, and its step of 10 with it | w=[100@0 110@15 5@30 12@45] | w=[110@15 5@30 12@45 20@60] | 20 |

An infinite value on a counter: no value while it is in the window. The
window of 4 holds it through column 5; at column 6 it holds 110, 120,
130 and 140, three steps of 10.

<!-- case: increase-non-finite-point; requires: canonical-form, select, increase; of: tree-requests-burst -->
```marble-planned
def a:   __name__=http_requests_total instance=1
t:       0     15        30    45    60    75
series:  a     a         a     a     a     a
value:   100   Infinity  110   120   130   140
out:     none  none      none  none  none  30
phase:   OK    OK        OK    OK    OK    FIRE
notify:  .     .         .     .     .     ●
```

`rate` over a duration window of 30 s. At column 5 the counter resets to
30, so the growth in the window is `60 + 30 = 90` over 30 s:

<!-- case: tree-requests-rate; requires: canonical-form, select, rate -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "requests_rate",
    "input": {
      "op": "rate",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "http_requests_total"
        }
      },
      "window": {
        "ms": 30000,
        "max_samples": 8
      }
    },
    "direction": "above",
    "threshold": 2.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "requests_rate@19c82c86cb13e729"
}
```

<!-- case: rate-duration-window; requires: canonical-form, select, rate; of: tree-requests-rate -->
```marble-planned
def a:   __name__=http_requests_total instance=1
t:       0     15  30  45    60
series:  a     a   a   a     a
value:   0     30  60  120   30
out:     none  2   2   3     3
phase:   OK    OK  OK  FIRE  FIRE
notify:  .     .   .   ●     .
```

Column 4: the window holds the points at 15, 30 and 45 (the point at 0 is
45 s old), growth `30 + 60 = 90` over 30 s. Column 5: the points at 30, 45
and 60, growth `60 + 30 = 90` over 30 s.

### 9.5. `ratio`

Divides one stream by another, key by key: the join of the language.

**Syntax**

```json
{
  "op": "ratio",
  "version": 1,
  "numerator": {
    "op": "sum",
    "version": 1,
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "errors"
      }
    },
    "by": [
      "service"
    ],
    "stale_after": 60000
  },
  "denominator": {
    "op": "sum",
    "version": 1,
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "requests"
      }
    },
    "by": [
      "service"
    ],
    "stale_after": 60000
  },
  "on": [
    "service"
  ]
}
```

**Parameters.** `on`: label names, 0 to 8: the key of the join.

**Input and output.** Two inputs, `numerator` and `denominator`. Each
MUST have exactly the key schema `on` (GRG0302) and both the same clock
(GRG0303). Output: key schema `on`, that clock.

**Every join is one to one.** A stream keyed by `on` has one value per
key, so a key has at most one value on each side. A stream of samples is
keyed by series and gets the key `on` only through an aggregation `by`
those names; a `decision` or a `delivery` has it when the check it names
is grouped by them. There is no many-to-one matching and nothing like
`group_left`: a side with several series per key is first aggregated, by
an operator the definition names.

**On arrival** of an update on either side, or both, for key `K`, with
`num` and `den` the current values of the two sides:

- if either side has no current value: emit `none`;
- otherwise emit `fl(num / den)`; a NaN result (`0 / 0`, or two
  infinities) is `none` (Section 14.3).

A missing side gives no value: not `0`, and not an alert. A step that
updates both sides is evaluated once, after both (Section 6.3).

**On the end of `K` on one side** while the other side has not ended:
that side has no current value from then on; emit `none`. When `K` has
ended on both sides it ends here (Section 6.6), and nothing is emitted.

The time of every update is that of Section 5.4.

**On time advance.** Nothing of its own. The sides' aggregations process
staleness; when one loses its last contribution it emits `none`, and that
is an arrival here.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `num` | the numerator's current value, or `none` | 2 |
| `den` | the denominator's current value, or `none` | 2 |
| `t` | the time of the key's last update | 1 |

State bound: 5 cells per key.

**Evidence.** `inputs`: the two sides' claims, numerator first; a missing
side is a claim with `"value": null`. Added member `missing`: `[]`, or the
names of the sides with no value.

**Errors.** GRG0302: a side's key schema is not exactly `on`. GRG0303:
the sides run on different clocks.

**Example.** Errors over requests per service, as gauges:

<!-- case: tree-error-share; requires: canonical-form, select, sum, ratio -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "error_share",
    "input": {
      "op": "ratio",
      "version": 1,
      "numerator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "errors"
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "denominator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "requests"
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "on": [
        "service"
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "error_share@fc68a9189043aab4"
}
```

The numerator arrives first and has nothing to be divided by. Later the
watermark at `t=78` finds the errors series silent for 63 s: the numerator
has no value, so neither has the ratio, and the key stays FIRING until a
value says otherwise.

<!-- case: ratio-one-side-arrives; requires: canonical-form, select, sum, ratio; of: tree-error-share -->
```marble-planned
def e:                   __name__=errors service=api
def r:                   __name__=requests service=api
t:                       0     5     15    20    78    79
series:                  e     r     e     r     WM    e
value:                   1     4     3     4     .     1
out@/input/numerator:    1     .     3     .     none  1
out@/input/denominator:  .     4     .     4     .     .
out:                     none  0.25  0.75  0.75  none  0.25
phase:                   OK    OK    FIRE  FIRE  FIRE  OK
notify:                  .     .     ●     .     .     ○
```

<!-- case: ratio-one-side-arrives-steps; trace: ratio-one-side-arrives; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | numerator 1: the denominator is missing | - | num=1, den=none, t=0 | none |
| 2 | denominator 4: 1 / 4 | num=1, den=none, t=0 | num=1, den=4, t=5 | 0.25 |
| 3 | numerator 3: 3 / 4 | num=1, den=4, t=5 | num=3, den=4, t=15 | 0.75 |
| 4 | denominator 4 again: 3 / 4 | num=3, den=4, t=15 | num=3, den=4, t=20 | 0.75 |
| 5 | numerator `none` (stale at watermark 78) | num=3, den=4, t=20 | num=none, den=4, t=78 | none |
| 6 | numerator 1: 1 / 4 | num=none, den=4, t=78 | num=1, den=4, t=79 | 0.25 |

At column 5 the requests series is 58 s old and stays.

### 9.6. `predict_linear`

The value a key would have `horizon` after its newest point, if it kept
to the straight line fitted through its window by least squares.

**Syntax**

```json
{
  "op": "predict_linear",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "tank_level"
    }
  },
  "window": {
    "samples": 4
  },
  "horizon": 16000
}
```

**Parameters.** `window`: a window of at least 2 samples. `horizon`: a
duration.

**Input and output.** Input: any stream. Output: the input's key schema
and clock.

#### The linear fit

`predict_linear` and `time_to` share one fit, defined here once. For the
points `(t(0), v(0)) ... (t(n-1), v(n-1))` of a window, oldest first:

    x(i) = float(t(i) - t(0))            time since the window's first point, in ms
    N    = float(n)
    Sx   = exact sum of x(i)
    Sy   = exact sum of v(i)
    Sxx  = exact sum of fl(x(i) * x(i))
    Sxy  = exact sum of fl(x(i) * v(i))
    D    = fl(fl(N * Sxx) - fl(Sx * Sx))
    b    = fl(fl(fl(N * Sxy) - fl(Sx * Sy)) / D)       the slope, per ms
    a    = fl(fl(Sy - fl(b * Sx)) / N)                 the value at x = 0

Each "exact sum" is rounded once (Section 14.2); every other operation is
one IEEE operation, in the order written (Section 14.1).

The fit **has no value** when `n < 2`, when `D = 0` (all points at one
time), or when `a` or `b` is not finite.

**Why time is centred on the window's first point.** A timestamp is about
`1.7e12` ms, and its square, about `2.9e24`, is far above `2^53`, the
largest range in which a float holds every integer. `N * Sxx` and
`Sx * Sx` would then be two numbers near `1e25` or more, each rounded to
a multiple of some billions, whose true difference (`n^2` times the
variance of the times) is smaller than that rounding for a window of a
minute. `D` would be noise: zero, or negative. With `x(i) = t(i) - t(0)`,
`x` is at most the window's span, its square is an exact integer for any
span under 26 hours (`x < 2^26.5` ms), and `D` is exact or nearly so. The
shift changes neither the slope nor any predicted value.

The cost: the sums cannot be carried from one point to the next, because
`t(0)` changes when the window slides and every `x(i)` with it. The fit
is recomputed over the window at each arrival, O(n) work with `n` at most
the window's size, which the definition bounds.

**On arrival** of a value: the point enters the key's window; with the
fit of the window and `x_last = x(n-1)`:

    emit fl(a + fl(b * fl(x_last + float(horizon))))

or `none` when the fit has no value. On `none`: emit `none`.

**On time advance.** Nothing.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `w=[v@t ...]` | the window's points, oldest first | 2 per point |

State bound: `2 * N` cells per key. The sums are not state: they are
recomputed.

**Evidence.** `inputs`: the window's first and last point. Added members:
`points`, `slope_per_ms` (`b`), `intercept` (`a`), `intercept_at` (`t(0)`),
`horizon`, `window`, `truncated`.

**Errors.** GRG0203: a window of fewer than 2 samples. GRG0202: `horizon`
out of range.

**Example.** A tank that loses 1000 units every 8 s (`b = -0.125` per ms),
looked at 16 s ahead:

<!-- case: tree-tank-empty-soon; requires: canonical-form, direction-below, select, predict_linear -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "tank_empty_soon",
    "input": {
      "op": "predict_linear",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "tank_level"
        }
      },
      "window": {
        "samples": 4
      },
      "horizon": 16000
    },
    "direction": "below",
    "threshold": 0.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "tank_empty_soon@039cfce0ec909e4d"
}
```

<!-- case: predict-linear-centred; requires: canonical-form, direction-below, select, predict_linear; of: tree-tank-empty-soon -->
```marble-planned
def a:   __name__=tank_level tank=1
t:       0     8     16    24     32
series:  a     a     a     a      a
value:   4000  3000  2000  1000   0
out:     none  1000  0     -1000  -2000
phase:   OK    OK    OK    FIRE   FIRE
notify:  .     .     .     ●      .
```

The window of each column, with time centred on its first point. In
column 5 the window has slid: its first point is at 8 s, so
every `x` is counted from there and the intercept `a` is the fitted value
at 8 s.

<!-- case: predict-linear-centred-steps; trace: predict-linear-centred; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | 4000 at 0: one point, no fit | - | w=[4000@0] | none |
| 2 | 3000 at 8: x = 0, 8000 | w=[4000@0] | w=[4000@0 3000@8] | 1000 |
| 3 | 2000 at 16: x = 0, 8000, 16000 | w=[4000@0 3000@8] | w=[4000@0 3000@8 2000@16] | 0 |
| 4 | 1000 at 24: x = 0, 8000, 16000, 24000 | w=[4000@0 3000@8 2000@16] | w=[4000@0 3000@8 2000@16 1000@24] | -1000 |
| 5 | 0 at 32: 4000@0 leaves; x = 0, 8000, 16000, 24000 from 8 s | w=[4000@0 3000@8 2000@16 1000@24] | w=[3000@8 2000@16 1000@24 0@32] | -2000 |

The sums behind each emitted value (informative; every number here is
exact in a float):

| # | N | Sx | Sy | Sxx | Sxy | D | b | a | x_last + horizon | a + b * that |
|---|---|---|---|---|---|---|---|---|---|---|
| 2 | 2 | 8000 | 7000 | 64000000 | 24000000 | 64000000 | -0.125 | 4000 | 24000 | 1000 |
| 3 | 3 | 24000 | 9000 | 320000000 | 56000000 | 384000000 | -0.125 | 4000 | 32000 | 0 |
| 4 | 4 | 48000 | 10000 | 896000000 | 80000000 | 1280000000 | -0.125 | 4000 | 40000 | -1000 |
| 5 | 4 | 48000 | 6000 | 896000000 | 32000000 | 1280000000 | -0.125 | 3000 | 40000 | -2000 |

Row 4 in full: `D = 4 * 896000000 - 48000 * 48000 = 3584000000 -
2304000000 = 1280000000`; `b = (4 * 80000000 - 48000 * 10000) /
1280000000 = -160000000 / 1280000000 = -0.125`; `a = (10000 - (-0.125 *
48000)) / 4 = 16000 / 4 = 4000`; the prediction is `4000 + (-0.125 *
40000) = -1000`.

### 9.7. `time_to`

How long until a key reaches a target, if it keeps to the same fitted
line: the answer to "when", where `predict_linear` answers "how much".

**Syntax**

```json
{
  "op": "time_to",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "tank_level"
    }
  },
  "window": {
    "samples": 2
  },
  "target": 0.0
}
```

**Parameters.** `window`: a window of at least 2 samples. `target`: a
finite float.

**Input and output.** Input: any stream. Output: the input's key schema
and clock; the value is a duration in milliseconds, as a float.

**On arrival** of a value: the point enters the key's window; with the
linear fit of Section 9.6 and

    now = fl(a + fl(b * x_last))       the fitted value at the newest point
    r   = fl(target - now)

emit, by the first rule that applies, every comparison as IEEE 754
compares (so `-0.0 = 0`, and `-0.0 < 0` is false):

1. the fit has no value: `none`;
2. `r = 0`: `0.0` (the line is at the target now);
3. `b = 0`: positive infinity (a flat line never reaches it);
4. `q = fl(r / b)` and `q < 0`: positive infinity (the line is moving
   away from the target, or crossed it in the past);
5. `q = 0`: `0.0` (a quotient that underflowed to either zero is "now");
6. otherwise `q`.

A zero is always emitted as `0.0`, never `-0.0`.

Positive infinity is a value, and means "never". With `direction`
`"below"` it is not below any threshold, so a key whose line has turned
away from the target resolves.

On `none`: emit `none`.

**On time advance.** Nothing.

**State.** As `predict_linear`: `w`, `2 * N` cells per key.

**Evidence.** As `predict_linear`, with `target` and `fitted_now` (`now`)
in place of `horizon`.

**Errors.** GRG0203, as `predict_linear`. GRG0201: `target` is negative
zero.

**Example.** The same tank, asked when it will be empty:

<!-- case: tree-tank-empty-in; requires: canonical-form, direction-below, select, time_to -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "tank_empty_in",
    "input": {
      "op": "time_to",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "tank_level"
        }
      },
      "window": {
        "samples": 2
      },
      "target": 0.0
    },
    "direction": "below",
    "threshold": 16000.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "tank_empty_in@f7b98b9e98c045fb"
}
```

<!-- case: time-to-target; requires: canonical-form, direction-below, select, time_to; of: tree-tank-empty-in -->
```marble-planned
def a:   __name__=tank_level tank=1
t:       0     8      16     24    32
series:  a     a      a      a     a
value:   4000  3000   2000   1000  0
out:     none  24000  16000  8000  0
phase:   OK    OK     OK     FIRE  FIRE
notify:  .     .      .      ●     .
```

Column 2: the window holds 4000 and 3000, so `b = -0.125`, `a = 4000`,
`now = 4000 + (-0.125 * 8000) = 3000`, `r = -3000` and `q = -3000 /
-0.125 = 24000`. Column 3: 16000 ms is not below 16000; the comparison is
strict. Column 5: the fitted line is at 0 now, so `r = 0` and rule 2
applies.

A line that is flat, or moving away, never reaches the target:

<!-- case: time-to-never; requires: canonical-form, direction-below, select, time_to; of: tree-tank-empty-in -->
```marble-planned
def a:   __name__=tank_level tank=1
t:       0     8         16        24
series:  a     a         a         a
value:   1000  1000      2000      1000
out:     none  Infinity  Infinity  8000
phase:   OK    OK        OK        FIRE
notify:  .     .         .         ●
```

Column 2: `b = 0` and `r = -1000`, rule 3. Column 3: the window holds
1000 and 2000, so `b = 0.125`, `now = 2000`, `r = -2000`, and `q =
-16000 < 0`: rule 4. Column 4: the window holds 2000 and 1000,
`b = -0.125`, `now = 1000`, `q = -1000 / -0.125 = 8000`.

Rule 4 has a consequence worth knowing: a line that has already passed
the target also gives "never". A level that sits at the target gives `0`
(rule 2), but one fitted slightly beyond it does not. A check that must
hold while a resource is exhausted states that with its threshold or its
`resolve_debounce`, or uses `predict_linear` (Appendix A.17).

### 9.8. `ewma_band`

How far a new value lies from the key's exponentially weighted mean, in
standard deviations: a z-score. The band is "the mean, give or take `k`
deviations"; a condition `above k` or `below -k` says the value left it.

**Syntax**

```json
{
  "op": "ewma_band",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "latency_ms"
    }
  },
  "alpha": 0.5,
  "min_samples": 2
}
```

**Parameters**

| Parameter | Type | Range |
|---|---|---|
| `alpha` | float | `0 < alpha <= 1`: the weight of the newest value |
| `min_samples` | count | 2 to 4294967295: values absorbed before a z-score is given |

The smoothing is per sample. A smoothing over a duration of data time
needs `exp`, which is not correctly rounded on every platform, so this
version has only the count form (Appendix A.14).

**Input and output.** Input: any stream. Output: the input's key schema
and clock; the value is the z-score.

**On arrival** of a value `x`, with the key's state `(mean, var, n)`:

1. If `x` is not finite: emit `none`; the state is unchanged.
2. If `n = 0`: the state becomes `(x, 0.0, 1)`; emit `none`.
3. Otherwise the z-score is taken against the state **before** this
   value, so a value does not dilute its own surprise:

       z = fl(fl(x - mean) / sqrt(var))

   Emit `z` when `n >= min_samples`, else `none`. A NaN `z` (`0 / 0`: no
   deviation and no spread) is `none`; a non-zero deviation over no
   spread is an infinity, which is a value.
4. Then the state absorbs `x`:

       d     = fl(x - mean)
       i     = fl(alpha * d)
       mean' = fl(mean + i)
       var'  = fl(fl(1 - alpha) * fl(var + fl(d * i)))
       n'    = min(n + 1, 4294967295)

   If `mean'` or `var'` is not finite, the state is left as it was: one
   value can never make the state unusable (Section 15.3).

On `none`: emit `none`; the state is unchanged.

**On time advance.** Nothing.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `mean` | the exponentially weighted mean | 1 |
| `var` | the exponentially weighted variance | 1 |
| `n` | values absorbed, saturating | 1 |

State bound: 3 cells per key, whatever the history: O(1).

This state depends on every value since the key began, or since the
check was defined if that is later (Section 6.7). No later value makes
it quite forget where it began. The values of `delivery` (Section 9.13)
and `absent` (Section 9.10) can depend on the definition's place without
a bound in time too (Section 6.7).

**Evidence.** `inputs`: the arriving point. Added members: `mean`,
`deviation` (`sqrt(var)`), both from before the point, `alpha`, and
`absorbed` (`n` before the point).

**Errors.** GRG0207: `alpha` outside `(0, 1]`. GRG0203: `min_samples`
below 2.

**Example.** `alpha = 0.5`, a z-score from the third value on, and an
alert when a value is more than 2 deviations above the mean:

<!-- case: tree-latency-anomaly; requires: canonical-form, select, ewma_band -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "latency_anomaly",
    "input": {
      "op": "ewma_band",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "latency_ms"
        }
      },
      "alpha": 0.5,
      "min_samples": 2
    },
    "direction": "above",
    "threshold": 2.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "latency_anomaly@475de4139b9996e2"
}
```

<!-- case: ewma-band-update; requires: canonical-form, select, ewma_band; of: tree-latency-anomaly -->
```marble-planned
def a:   __name__=latency_ms service=api
t:       0     15    30    45
series:  a     a     a     a
value:   10    12    14    12.5
out:     none  none  3     0
phase:   OK    OK    FIRE  OK
notify:  .     .     ●     ○
```

<!-- case: ewma-band-update-steps; trace: ewma-band-update; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | 10: the first value | - | mean=10, var=0, n=1 | none |
| 2 | 12: n = 1 is below `min_samples`; d = 2, i = 1 | mean=10, var=0, n=1 | mean=11, var=1, n=2 | none |
| 3 | 14: z = (14 - 11) / sqrt(1) = 3; d = 3, i = 1.5 | mean=11, var=1, n=2 | mean=12.5, var=2.75, n=3 | 3 |
| 4 | 12.5: z = 0 / sqrt(2.75) = 0; d = 0, i = 0 | mean=12.5, var=2.75, n=3 | mean=12.5, var=1.375, n=4 | 0 |

Row 2: `var' = (1 - 0.5) * (0 + 2 * 1) = 1`. Row 3: `var' = 0.5 * (1 + 3
* 1.5) = 2.75`. Row 4: `var' = 0.5 * (2.75 + 0) = 1.375`.

The band before the third value, two deviations wide (informative):

```text
value
 14 |              x          <- outside: z = 3
 13 |- - - - - - - - - - -    mean + 2 deviations = 13
 12 |        x
 11 |---------------------    mean = 11, deviation = 1
 10 |  x
  9 |- - - - - - - - - - -    mean - 2 deviations = 9
    +--+-----+-----+------ t
       0     15    30
```

### 9.9. `count_over`

How many of the points in a window lie beyond a level: the tolerance for
dips that a count of consecutive samples lacks. "At least 3 of the last
5 above 0.9" is `count_over` with a window of 5 and a condition `above
2`.

**Syntax**

```json
{
  "op": "count_over",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "cpu_usage"
    }
  },
  "direction": "above",
  "level": 0.9,
  "window": {
    "samples": 5
  }
}
```

**Parameters**

| Parameter | Type | Range |
|---|---|---|
| `direction` | enum | `"above"` (`v > level`) or `"below"` (`v < level`) |
| `level` | float | finite |
| `window` | window | at least 1 sample |

**Input and output.** Input: any stream. Output: the input's key schema
and clock; the value is a whole number as a float.

**On arrival** of a value: the point enters the key's window; emit the
number of points in the window that are beyond `level`, strictly. It emits
from the first point: a window not yet full counts what it holds.

On `none`: emit `none`; the window is unchanged.

**On time advance.** Nothing.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `ring=[b ...]` | per point of the window, oldest first: 1 when beyond the level, else 0. With a duration window each is written `b@t`, with the point's time; with a count window the times are not state | 1 per point (count window), 2 per point (duration window) |
| `k` | how many are 1 | 1 |

State bound: `N + 1` cells per key with a count window, `2 * N + 1` with
a duration window.

**Evidence.** `inputs`: the window's points that are beyond the level.
Added members: `points`, `direction`, `level`, `window`, `truncated`.

**Errors.** GRG0207: `direction` is neither value. GRG0201: `level` is
negative zero. GRG0203: a window of no samples. GRG0603 (warning): a
condition that no count of the window can meet (Section 13.6).

**Example.** Three of the last five above 0.9. The dip at column 5 does
not end the alert; a consecutive count would have reset.

<!-- case: tree-cpu-mostly-high; requires: canonical-form, select, count_over -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_mostly_high",
    "input": {
      "op": "count_over",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "level": 0.9,
      "window": {
        "samples": 5
      }
    },
    "direction": "above",
    "threshold": 2.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "cpu_mostly_high@f788eb7710589891"
}
```

<!-- case: count-over-ring; requires: canonical-form, select, count_over; of: tree-cpu-mostly-high -->
```marble-planned
def a:   __name__=cpu_usage host=a
t:       0     15   30    45    60    75   90   105
series:  a     a    a     a     a     a    a    a
value:   0.95  0.2  0.95  0.95  0.2   0.2  0.2  0.95
out:     1     1    2     3     3     2    2    2
phase:   OK    OK   OK    FIRE  FIRE  OK   OK   OK
notify:  .     .    .     ●     .     ○    .    .
```

<!-- case: count-over-ring-steps; trace: count-over-ring; node: /input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | 0.95: beyond | - | ring=[1], k=1 | 1 |
| 2 | 0.2 | ring=[1], k=1 | ring=[1 0], k=1 | 1 |
| 3 | 0.95: beyond | ring=[1 0], k=1 | ring=[1 0 1], k=2 | 2 |
| 4 | 0.95: beyond | ring=[1 0 1], k=2 | ring=[1 0 1 1], k=3 | 3 |
| 5 | 0.2: the ring is full | ring=[1 0 1 1], k=3 | ring=[1 0 1 1 0], k=3 | 3 |
| 6 | 0.2: the oldest, a 1, leaves | ring=[1 0 1 1 0], k=3 | ring=[0 1 1 0 0], k=2 | 2 |
| 7 | 0.2: the oldest, a 0, leaves | ring=[0 1 1 0 0], k=2 | ring=[1 1 0 0 0], k=2 | 2 |
| 8 | 0.95: beyond; the oldest, a 1, leaves | ring=[1 1 0 0 0], k=2 | ring=[1 0 0 0 1], k=2 | 2 |

### 9.10. `absent`

Turns the silence of a key into a value: `1` while the key has been
silent for longer than `after`, `0` when it reports.

**Syntax**

```json
{
  "op": "absent",
  "version": 1,
  "input": {
    "op": "select",
    "version": 1,
    "matcher": {
      "__name__": "heartbeat"
    }
  },
  "after": 30000
}
```

**Parameters.** `after`: a duration, on the input's clock.

**Input and output.** Input: any stream. Output: the input's key schema
and clock; the value is `0.0` or `1.0`.

**On arrival** of a value at time `t`: the key's `seen` becomes `t`; emit
`0.0`.

On `none`: nothing. `none` is not a report, and the key's `seen` is
unchanged. (This is the exception to rule 1 of Section 4.6.)

**On time advance** to `T`: for each key with `T - seen > after`, emit
`1.0` at time `T`. It is emitted at every time advance while the key
stays silent, so a duration debounce downstream can run out. A key
exactly `after` silent is not absent.

`absent` knows only keys that reported at least once: a key that never
existed cannot be told from one nobody expects (Appendix A.17). A key is
forgotten when it ends (Section 6.6), and then the series phase machine closes
it by the DROPPED edge.

A shard whose every series is silent gets no watermark, so `absent`
says nothing about it. Noticing a wholly silent shard needs wall-clock
ticks, not this operator.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `seen` | the time of the key's last value | 1 |

State bound: 1 cell per key.

**Evidence.** `inputs`: the key's last value, as a row. Added members:
`silent_for` (`T - seen`, on time advance; `0` on arrival) and `after`.

**Errors.** GRG0202: `after` out of range. GRG0602 (warning): a count
debounce on a stream that time advance drives counts watermarks, not
scrapes; use a duration (Section 13.6).

**Example.** A heartbeat that stops after 15 s and returns at 65 s:

<!-- case: tree-heartbeat-lost; requires: canonical-form, select, absent -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "heartbeat_lost",
    "input": {
      "op": "absent",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "heartbeat"
        }
      },
      "after": 30000
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "heartbeat_lost@a07b7d6b8e59f595"
}
```

<!-- case: absent-silence-and-return; requires: canonical-form, select, absent; of: tree-heartbeat-lost -->
```marble-planned
def h:   __name__=heartbeat host=a
t:       0   15  45  46    60    65
series:  h   h   WM  WM    WM    h
value:   1   1   .   .     .     1
out:     0   0   .   1     1     0
phase:   OK  OK  OK  FIRE  FIRE  OK
notify:  .   .   .   ●     .     ○
```

Column 3: the key is exactly 30 s silent, which is not longer than
`after`. Column 4: 31 s.

### 9.11. Event inputs

`select` reads samples. Two more leaves (and `all_firing` and
`any_firing`, which name several checks, Section 9.14) read facts, so a
check can be about what other checks decided and about what was
delivered. They share these rules:

- The node names a check of the same shard by `check` (its name) and
  `check_version` (the 16 hexadecimal digits of its identity). Both are
  REQUIRED. A config file names only the check; the compiler's front
  end writes the version (Section 11.2).
- The named check MUST exist in the same config with exactly that version
  (GRG0401, GRG0403), and the check graph MUST stay acyclic (GRG0402).
- The output's key schema is the named check's `independent_by` (the
  empty list when it has none): a key is one of its alerts.
- **A check is OK for a group from the first time it evaluates it.** A
  check **evaluates** a group when its series phase machine takes an update
  with a value for a key of that group. Before a check has evaluated a
  group, a reader has no state for it. From the first evaluation the
  reader sees, the state is the alert's: OK, or FIRING. So "this check
  is not firing" needs no fact of its own: it follows from the samples
  in the log, and a replay derives it at the same event. A reader is
  evaluated after the check it reads (Section 6.4), so it sees the
  state as it is after the same event. `decision`, `all_firing` and
  `any_firing` read this way; `delivery` reads delivery facts only.
- These leaves take no matcher: a fact is selected by the alert it is
  about.

### 9.12. `decision`

The state of another check's alerts as a stream: `1` while an alert is
FIRING, `0` when it is OK.

**Syntax**

```json
{
  "op": "decision",
  "version": 1,
  "check": "cpu_hot",
  "check_version": "d988008189fba5c4"
}
```

**Parameters.** `check`: a check's name. `check_version`: 16 lowercase
hexadecimal digits.

**Input and output.** No input. Output: key schema as Section 9.11; the
clock of the named check's stream.

Every update below is stamped by Section 5.4: with `p` the time of the
key's previous update, an update caused at time `x` carries
`max(p, x)`. An alert's changes are not ordered in time (Section 5.6),
so the maximum is what keeps this stream's time from going back.

**On arrival**, for group `g` of the named identity:

- its **first evaluation** of `g` that this node sees (Section 9.11), at
  the time `t` of the update the named check evaluated: emit
  `(g, t, 0.0)` when the alert is OK after that update, and
  `(g, t, 1.0)` when it is FIRING. An `AlertChanged` made by that same
  update is not a second arrival;
- any other `AlertChanged` for `g`, at the decision's time `t` (Section
  5.6): to FIRING, emit `(g, max(p, t), 1.0)`; to OK, emit
  `(g, max(p, t), 0.0)`.

So the stream has a `0` for an alert that has never fired, from the
first sample its check saw, and a condition `below 0.5` over it can
hold.

**On time advance** to `T` on its clock: for each key whose alert is
FIRING, emit `(g, max(p, T), 1.0)`. This is what lets a duration
debounce over a decision run out while the alert stays as it is.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `firing` | 1 while the key's alert is FIRING, else 0 | 1 |
| `t` | the time of the key's last update | 1 |

State bound: 2 cells per key.

**Evidence.** `inputs`: the `AlertChanged` fact, as a row with its LSN,
`check`, `version`, `group` and state; on time advance, the fact that
last changed the alert. For a first evaluation that changed no alert,
the row is the update the named check evaluated, as that check's own
evidence gives it (for a check over `select`, the sample row), with
`check`, `version`, `group` and the alert's state after it. That is OK,
or FIRING when the alert opened before this check was defined (Section
6.7): the `AlertChanged` that opened it is not cited, as this check was
never given it. On time advance the same row stands until the alert
changes.

**Errors.** GRG0401, GRG0402, GRG0403.

**Example.** `cpu_hot` fires at once; `cpu_hot_long` fires when
`cpu_hot` has been firing for 30 s.

<!-- case: tree-cpu-hot; requires: canonical-form, select -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_hot",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "cpu_hot@d988008189fba5c4"
}
```

<!-- case: tree-cpu-hot-long; requires: canonical-form, select, decision -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_hot_long",
    "input": {
      "op": "decision",
      "version": 1,
      "check": "cpu_hot",
      "check_version": "d988008189fba5c4"
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": {
      "ms": 30000
    },
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "cpu_hot_long@6b26ffbb79c07c04"
}
```

```mermaid
flowchart LR
  S["samples of cpu_usage"] --> H["cpu_hot"]
  H -- "AlertChanged" --> L["cpu_hot_long"]
  W["watermark"] -. "time advance" .-> L
```

One batch of five events. At each event `cpu_hot` is evaluated first,
and what it decides reaches `cpu_hot_long` at the same event (Section
6.4):

<!-- case: decision-topological; requires: canonical-form, select, decision; of: tree-cpu-hot, tree-cpu-hot-long -->
```marble-planned
def a:                __name__=cpu_usage host=a
t:                    0     15    15    30    30
series:               a     a     WM    a     WM
value:                0.95  0.95  .     0.95  .
cpu_hot.phase:        FIRE  FIRE  FIRE  FIRE  FIRE
cpu_hot.notify:       ●     .     .     .     .
cpu_hot_long.out:     1     .     1     .     1
cpu_hot_long.count:   1     1     2     2     .
cpu_hot_long.phase:   PEND  PEND  PEND  PEND  FIRE
cpu_hot_long.notify:  .     .     .     .     ●
```

<!-- case: decision-topological-steps; trace: decision-topological; node: cpu_hot_long#/input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | sample 0.95 at 0: `cpu_hot` decides OK to FIRING first; that decision arrives here | - | firing=1, t=0 | 1 |
| 2 | sample 0.95 at 15: `cpu_hot` decides nothing | firing=1, t=0 | firing=1, t=0 | . |
| 3 | watermark 15: time advance | firing=1, t=0 | firing=1, t=15 | 1 |
| 4 | sample 0.95 at 30: `cpu_hot` decides nothing | firing=1, t=15 | firing=1, t=15 | . |
| 5 | watermark 30: time advance; 30 s since the window opened | firing=1, t=15 | firing=1, t=30 | 1 |

**A late sample.** A sample may carry a time below the watermark
(Section 5.3). Here `cpu_hot` resolves at 35 s, after the watermark of
40 s has already given `cpu_hot_long` an update at 40 s. The `decision`
node stamps the resolve `max(40, 35) = 40`, so `cpu_hot_long` cancels
its window at 40 s, not at 35 s. `cpu_hot.at` and `cpu_hot_long.at` are
the times of the two checks' decisions.

<!-- case: decision-late-sample; requires: canonical-form, select, decision; of: tree-cpu-hot, tree-cpu-hot-long -->
```marble-planned
def a:                __name__=cpu_usage host=a
t:                    30    40    35   45    75
series:               a     WM    a    a     WM
value:                0.95  .     0.2  0.95  .
cpu_hot.phase:        FIRE  FIRE  OK   FIRE  FIRE
cpu_hot.notify:       ●     .     ○    ●     .
cpu_hot.at:           30    .     35   45    .
cpu_hot_long.out:     1     1     0    1     1
cpu_hot_long.count:   1     2     .    1     .
cpu_hot_long.phase:   PEND  PEND  OK   PEND  FIRE
cpu_hot_long.notify:  .     .     .    .     ●
cpu_hot_long.at:      30    .     40   45    75
```

<!-- case: decision-late-sample-steps; trace: decision-late-sample; node: cpu_hot_long#/input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | sample 0.95 at 30: `cpu_hot` fires at 30 | - | firing=1, t=30 | 1 |
| 2 | watermark 40: time advance | firing=1, t=30 | firing=1, t=40 | 1 |
| 3 | sample 0.2 at 35: `cpu_hot` resolves at 35; stamped `max(40, 35)` | firing=1, t=40 | firing=0, t=40 | 0 |
| 4 | sample 0.95 at 45: `cpu_hot` fires at 45 | firing=0, t=40 | firing=1, t=45 | 1 |
| 5 | watermark 75: time advance; 30 s since the window opened at 45 | firing=1, t=45 | firing=1, t=75 | 1 |

**Two steps at one event.** `queue_deep` (Section 9.3) resolves at the
watermark of `t=80`, when one of its two contributions goes stale and the
sum falls to 7.5. `queue_deep_long` reads it and fires when `queue_deep`
has been firing for 60 s:

<!-- case: tree-queue-deep-long; requires: canonical-form, select, sum, decision -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "queue_deep_long",
    "input": {
      "op": "decision",
      "version": 1,
      "check": "queue_deep",
      "check_version": "74b480986df0d016"
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": {
      "ms": 60000
    },
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "queue_deep_long@098dea1a5aafa441"
}
```

<!-- case: decision-resolves-at-watermark; requires: canonical-form, select, sum, decision; of: tree-queue-deep, tree-queue-deep-long -->
```marble-planned
def a:                   __name__=queue_depth service=api instance=1
def b:                   __name__=queue_depth service=api instance=2
t:                       0   5   15  20    30    80
series:                  a   b   a   b     WM    WM
value:                   5   7   6   7.5   .     .
queue_deep.out:          5   12  13  13.5  .     7.5
queue_deep.phase:        OK  OK  OK  FIRE  FIRE  OK
queue_deep.notify:       .   .   .   ●     .     ○
queue_deep_long.out:     0   .   .   1     1     1>0
queue_deep_long.count:   .   .   .   1     2     .
queue_deep_long.phase:   OK  OK  OK  PEND  PEND  OK
queue_deep_long.notify:  .   .   .   .     .     ●>○
```

- Column 1: `queue_deep` evaluates its one group for the first time and
  stays OK, so `queue_deep_long` reads a 0. Columns 2 and 3 change no
  alert and are no first evaluation: nothing arrives.
- Column 5: at the watermark of 30 neither contribution is stale (15 s
  and 10 s old), so `queue_deep` emits nothing. `queue_deep_long` has a
  time-advance step: its alert is FIRING, so it emits 1 at 30 s, 10 s
  after the window opened at 20 s.
- Column 6: `queue_deep` is evaluated first. `a` is 65 s old and leaves,
  the sum is 7.5, and the alert resolves. `queue_deep_long` then has two
  steps (Section 6.3). In its time-advance step the `decision` node's
  `firing` is still 1, so it emits 1 at 80 s: exactly 60 s after the
  window opened, which holds the debounce, FIRED. In its
  arrival step the resolve arrives: it emits 0, and with no
  `resolve_debounce` the key is RESOLVED. Both decisions are made, in
  that order, at one event; `1>0` and `●>○` write the two steps of the
  column.

### 9.13. `delivery`

For how long a delivered FIRING notification of another check's alert has
gone unacknowledged, in wall time: the input of escalation.

**Syntax**

```json
{
  "op": "delivery",
  "version": 1,
  "check": "cpu_hot",
  "check_version": "d988008189fba5c4"
}
```

**Parameters.** As `decision`.

**Input and output.** No input. Output: key schema as Section 9.11; clock
`wall`; the value is a duration in milliseconds, as a float.

Every update below is stamped by Section 5.4: with `p` the time of the
key's previous update, an update caused at time `x` carries
`max(p, x)`. A `Delivered` fact may be written after a tick that states
a later time, so its `at` can be less than `p`.

**On arrival**, for the alert `g` of the named identity:

- a `Delivered` fact holding a delivery of a FIRING notification, at wall
  time `at`: if the key's `sent` is unset, it becomes `at`; emit
  `(g, max(p, at), 0.0)`. If it is set, nothing: a repeated delivery
  (delivery is at least once) does not restart the wait.
- a delivery of an OK notification, or an acknowledgement, at `at`:
  `sent` becomes unset; emit `(g, max(p, at), 0.0)`.

**On time advance** to `T` on the wall clock: for each key whose `sent`
is set, emit `(g, max(p, T), float(max(0, T - sent)))`.

`sent` is the fact's own `at`, not the stamped time: the wait is
measured from when the notification was delivered.

So the value is `0` while nothing is waiting for a person, and grows with
the ticks while something is. Its precision is one tick interval.

The acknowledgement fact is planned and has no schema yet (Appendix
A.11). Until it exists, only the delivery of the alert's resolve ends
the wait.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `sent` | the wall time of the first unacknowledged FIRING delivery, or unset | 2 |
| `t` | the time of the key's last update | 1 |

State bound: 3 cells per key.

**Evidence.** `inputs`: the `Delivered` fact that set `sent`, as a row
with its LSN, recipient, channel and `at`, and on time advance the tick,
as a row with its LSN and `T`. Added member: `unacknowledged_for`.

**Errors.** GRG0401, GRG0402, GRG0403. GRG0303 when it is joined with a
stream on the `data` clock.

**Example.** Section 19.4.

### 9.14. `all_firing` and `any_firing`

Several checks' alerts as one stream: `all_firing` is `1` while every
named check's alert is FIRING, `any_firing` while at least one is. They
are how a check says "and" and "or" (Section 10.1).

Their arguments are checks, never streams: a node names two or more
checks and has no input node. So the language needs no boolean kind of
stream, and what is combined is always something that was decided and
written to the log.

**Syntax**

```json
{
  "op": "all_firing",
  "version": 1,
  "checks": [
    {
      "check": "cpu_hot",
      "check_version": "d988008189fba5c4"
    },
    {
      "check": "queue_deep",
      "check_version": "74b480986df0d016"
    }
  ]
}
```

**Parameters**

| Parameter | Type | Range |
|---|---|---|
| `checks` | a list of check references | 2 to 8 references, in ascending order, no two equal |

A **check reference** is an object with exactly the members `check` (a
check's name) and `check_version` (16 lowercase hexadecimal digits), as
the two parameters of `decision` (Sections 9.11, 9.12).

References are ordered by their canonical bytes (Section 7.4), compared
byte by byte, and by nothing else. That is **not** the order of the
names: in the bytes a name is followed by its closing quote (`"`, byte
0x22), and a character outside ASCII is written as an escape that
starts with `\` (0x5C). So `a b` and `a!` come before `a` (a space and
`!` are below the quote), and `é` comes before `z`. An implementation
that orders by name writes lists that `ingest` refuses
(`refuse-all-firing-order-is-by-bytes`, Section 13.5). The list MUST be in
ascending order, and no two references may be equal. "All of a and b"
and "all of b and a" are one meaning, so they have one spelling and one
identity. As everywhere in the canonical form, the order is a rule of
validation: an unsorted list is refused, not put in order (Section 7.4,
rule 7). A front end that offers the spelling `all_firing(b, a)` writes
the list sorted (Section 21).

**Input and output.** No input node. Each named check gives a stream as
`decision` does: its key schema is that check's `independent_by` (the
empty list when it has none), and its clock that of the check's stream.
Every named check MUST have the same key schema as the first of the
list (GRG0302) and all the same clock (GRG0303). The first reference is
the point of comparison by choice, to make the report exact: when the
first is the odd one out, every other reference is reported, and that
is deliberate. Output: that key
schema and that clock; the value is `0.0` or `1.0`.

**Keys join one to one**, as in `ratio` (Section 9.5): a key of the
output is one group, and each named check has at most one alert for it.
There is no matching of one alert against many.

**State of a named check for a key** (Section 9.11): **never
evaluated**, until the first time this node sees the check evaluate
that group; from then on OK or FIRING, the state of the check's alert
for the group. It never returns to never evaluated while this check
lives.

**The value** for a key:

| | `all_firing` | `any_firing` |
|---|---|---|
| some named check has not evaluated the key since this check was defined | `none` | `none` |
| otherwise | `1.0` when every one is FIRING, else `0.0` | `1.0` when at least one is FIRING, else `0.0` |

A check that has not evaluated the key since then gives no value, not
`0`: the rule of a missing side of a join (Section 9.5), and `none` never
moves a phase (Section 4.6). A check that has evaluated it and never fired is
OK. So `any_firing` fires with the first side that fires, once every
named check has seen a sample for the key (Appendix A.19).

Every update below is stamped by Section 5.4: with `p` the time of the
key's previous update, an update caused at time `x` carries `max(p, x)`.

**On arrival**, for group `g` and one of the named identities:

- its **first evaluation** of `g` that this node sees, at the time `t`
  of the update the named check evaluated: that check's state for `g`
  becomes OK or FIRING, as its alert is after that update. An
  `AlertChanged` made by that same update is not a second arrival;
- any other `AlertChanged` for `g`, at the decision's time `t` (Section
  5.6): that check's state for `g` becomes FIRING or OK.

Either way, emit `(g, max(p, t), value)`, the value of the table above,
`none` included. When two named checks arrive at one event, each is its
own arrival step, in the order they happened (Section 6.3).

**On time advance** to `T` on its clock: for each key whose value is
`1.0`, emit `(g, max(p, T), 1.0)`, as `decision` does, so a duration
debounce over it can run out.

**State**

| Field | Meaning | Cells |
|---|---|---|
| `s` | for each reference of `checks`, in the list's order: `1` FIRING, `0` OK, `none` never evaluated | 1 per reference |
| `t` | the time of the key's last update | 1 |

State bound: `n + 1` cells per key, with `n` the number of references:
at most 9.

A key does not end while the check that reads it lives, as for
`decision` (Section 6.6).

**Evidence.** `inputs`: one row per reference, in the list's order:

- for a check whose alert has changed since this check was defined: the `AlertChanged` fact that last
  changed it for the group, as a row with its LSN, `check`, `version`,
  `group` and state;
- for a check whose alert has not changed since: the update of its first
  evaluation that this node saw, the one that created the key's state, as that check's own
  evidence gives it (for a check over `select`, the sample row), with
  `check`, `version`, `group` and the alert's state after it: OK, or
  FIRING when the alert opened before this check was defined (Section
  6.7);
- for a check that has not evaluated the key since this check was
  defined: a claim with `"value": null`.

Added member `missing`: `[]`, or the names of the checks that have not
evaluated the key since this check was defined.

**Errors.** GRG0208: `checks` has fewer than 2 or more than 8
references, is not in ascending order, or holds two equal references.
GRG0401, GRG0402, GRG0403, for each reference, as for `decision`.
GRG0302: a named check whose key schema is not that of the first.
GRG0303: named checks on different clocks.

**Example.** `cpu_hot` (Section 9.12) and `queue_deep` (Section 9.3)
both report one alert, so both have the key `[]`, and both run on the
`data` clock.

<!-- case: tree-hot-and-deep; requires: canonical-form, select, sum, all_firing -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "hot_and_deep",
    "input": {
      "op": "all_firing",
      "version": 1,
      "checks": [
        {
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        },
        {
          "check": "queue_deep",
          "check_version": "74b480986df0d016"
        }
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "hot_and_deep@7b286e9011e6349b"
}
```

The identity does not depend on the order in which an author names the
two checks: `cpu_hot` sorts before `queue_deep`, there is no second
spelling to hash, and the same list the other way round is refused
(`refuse-all-firing-unsorted`, Section 13.5).

<!-- case: tree-hot-or-deep; requires: canonical-form, select, sum, any_firing -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "hot_or_deep",
    "input": {
      "op": "any_firing",
      "version": 1,
      "checks": [
        {
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        },
        {
          "check": "queue_deep",
          "check_version": "74b480986df0d016"
        }
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "hot_or_deep@a34cfc52e67c7a54"
}
```

**All.** `c` is a CPU, `q` the one instance of a queue. At column 1
`cpu_hot` fires, and `queue_deep` has seen no sample yet: no value,
and no phase moves. At column 2 `queue_deep` fires too. At column 4 it
resolves, and one side going OK resolves the whole.

<!-- case: all-firing-resolves-with-one-side; requires: canonical-form, select, sum, all_firing; of: tree-cpu-hot, tree-queue-deep, tree-hot-and-deep -->
```marble-planned
def c:                __name__=cpu_usage host=a
def q:                __name__=queue_depth service=api instance=1
t:                    0     5     10    15    30
series:               c     q     WM    q     q
value:                0.95  14    .     12    15
cpu_hot.phase:        FIRE  FIRE  FIRE  FIRE  FIRE
cpu_hot.notify:       ●     .     .     .     .
queue_deep.phase:     OK    FIRE  FIRE  OK    FIRE
queue_deep.notify:    .     ●     .     ○     ●
hot_and_deep.out:     none  1     1     0     1
hot_and_deep.phase:   OK    FIRE  FIRE  OK    FIRE
hot_and_deep.notify:  .     ●     .     ○     ●
```

<!-- case: all-firing-resolves-with-one-side-steps; trace: all-firing-resolves-with-one-side; node: hot_and_deep#/input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | `cpu_hot` fires at 0; `queue_deep` has never been evaluated | - | s=[1 none], t=0 | none |
| 2 | `queue_deep` fires at 5: both FIRING | s=[1 none], t=0 | s=[1 1], t=5 | 1 |
| 3 | watermark 10: time advance, the value is 1 | s=[1 1], t=5 | s=[1 1], t=10 | 1 |
| 4 | `queue_deep` resolves at 15 | s=[1 1], t=10 | s=[1 0], t=15 | 0 |
| 5 | `queue_deep` fires at 30 | s=[1 0], t=15 | s=[1 1], t=30 | 1 |

**Any.** The same two checks. At column 1 `cpu_hot` is FIRING, and
`any_firing` has no value: `queue_deep` has seen no sample. At column 2
`queue_deep` evaluates its first sample and stays OK. That is no
`AlertChanged`, but it is its first evaluation: both sides now have a
state, one of them FIRING, and `hot_or_deep` fires with the first side.
At column 3 the second side fires too, at column 4 it resolves, and the
value stays 1. At column 5 neither fires.

<!-- case: any-firing-fires-with-first-side; requires: canonical-form, select, sum, any_firing; of: tree-cpu-hot, tree-queue-deep, tree-hot-or-deep -->
```marble-planned
def c:               __name__=cpu_usage host=a
def q:               __name__=queue_depth service=api instance=1
t:                   0     5     15    20    30
series:              c     q     q     q     c
value:               0.95  12    14    12    0.2
cpu_hot.phase:       FIRE  FIRE  FIRE  FIRE  OK
cpu_hot.notify:      ●     .     .     .     ○
queue_deep.phase:    OK    OK    FIRE  OK    OK
queue_deep.notify:   .     .     ●     ○     .
hot_or_deep.out:     none  1     1     1     0
hot_or_deep.phase:   OK    FIRE  FIRE  FIRE  OK
hot_or_deep.notify:  .     ●     .     .     ○
```

<!-- case: any-firing-fires-with-first-side-steps; trace: any-firing-fires-with-first-side; node: hot_or_deep#/input -->
| # | event | state before | state after | emits |
|---|---|---|---|---|
| 1 | `cpu_hot` fires at 0; `queue_deep` has never been evaluated | - | s=[1 none], t=0 | none |
| 2 | `queue_deep` evaluates 12 at 5, its first sample: OK | s=[1 none], t=0 | s=[1 0], t=5 | 1 |
| 3 | `queue_deep` fires at 15 | s=[1 0], t=5 | s=[1 1], t=15 | 1 |
| 4 | `queue_deep` resolves at 20 | s=[1 1], t=15 | s=[1 0], t=20 | 1 |
| 5 | `cpu_hot` resolves at 30 | s=[1 0], t=20 | s=[0 0], t=30 | 0 |

## 10. The condition and the series phase machine

### 10.1. One condition, one machine

Every check ends the same way: the root stream of its tree is compared
with a threshold, and the result drives the series phase machine, one
instance per key of the root stream. A check has exactly one condition.
There is no `and`, `or` or second threshold in a definition: a second
condition is a second check.

`all_firing` and `any_firing` (Section 9.14) do not change that. A check
over one of them still has one tree, one root stream and one condition:
the root is `1` or `0`, and the condition is `above 0.5`, which a front
end writes for the author. The "and" is an operator over what other
checks decided, each with its own one condition; it is not a second
condition in this one.

### 10.2. The condition

For an update with a value `v`:

| `direction` | The condition **holds** when |
|---|---|
| `"above"` | `v > threshold` |
| `"below"` | `v < threshold` |

Both comparisons are strict: a value equal to the threshold does not
hold. An infinity is compared as IEEE 754 compares it. `threshold` is
finite.

### 10.3. Debounce

`debounce` is the wait before firing, `resolve_debounce` the wait before
resolving. Each is one of:

| Canonical JSON | Held when |
|---|---|
| `null` | at once |
| `{"samples": n}` | the window holds `n` updates in a row on the same side, the one that opened it counted as 1 |
| `{"ms": d}` | an update arrives at least `d` after the window's first, on the stream's clock |

A window is `(since, count)`: the time of its first update and how many
it holds. Only PENDING and RESOLVING have one. `count` saturates at
4294967295.

`max_gap`: when set, an update that arrives more than `max_gap` after the
key's previous update restarts a running window at that update, with a
count of 1. A gap never changes the phase by itself.

### 10.4. The machine

```mermaid
stateDiagram-v2
  [*] --> OK
  OK --> PENDING: holds, debounce not held (PENDING_ENTERED)
  OK --> FIRING: holds, debounce held (FIRED)
  PENDING --> PENDING: holds after a gap (WINDOW_RESTARTED)
  PENDING --> FIRING: holds, debounce held (FIRED)
  PENDING --> OK: does not hold (PENDING_CANCELLED)
  FIRING --> RESOLVING: does not hold, resolve_debounce not held (RESOLVING_ENTERED)
  FIRING --> OK: does not hold, resolve_debounce held (RESOLVED)
  RESOLVING --> RESOLVING: does not hold after a gap (WINDOW_RESTARTED)
  RESOLVING --> OK: does not hold, resolve_debounce held (RESOLVED)
  RESOLVING --> FIRING: holds (RESOLVING_CANCELLED)
  PENDING --> OK: key ended (DROPPED)
  FIRING --> OK: key ended (DROPPED)
  RESOLVING --> OK: key ended (DROPPED)
```

For an update with a value, with `holds` from Section 10.2:

| Phase | `holds` | Next |
|---|---|---|
| OK | yes | a window opens at this update, count 1; FIRING if `debounce` is held, else PENDING |
| PENDING | yes | the window continues (or restarts after a gap); FIRING if held, else PENDING |
| OK, PENDING | no | OK, no window |
| FIRING | no | a window opens at this update, count 1; OK if `resolve_debounce` is held, else RESOLVING |
| RESOLVING | no | the window continues (or restarts after a gap); OK if held, else RESOLVING |
| FIRING, RESOLVING | yes | FIRING, no window |

Rules:

- The states are exactly OK, PENDING, FIRING and RESOLVING. RESOLVING is
  FIRING to the outside.
- The edges are exactly those drawn, and the table below sends every
  phase and every outcome of the condition along one of them. A move that
  is not drawn can therefore come only from a state that evaluation
  never makes, such as one decoded from a damaged snapshot. A decoder of
  state MUST refuse a state that is not one of the machine's (a window
  on OK or FIRING, none on PENDING or RESOLVING), and an implementation
  that meets an undrawn move MUST quarantine the check rather than record
  a phase nobody drew.
- An update whose value is `none` does nothing: no phase changes, no
  window counts it, and no window is broken by it. It is not the key's
  "previous update" for `max_gap`.
- A key with no state is OK.

Each edge is a decision, recorded as a fact (`SeriesPhaseChanged`) with
the window it concerns. A count going up within a window is not an edge.

The cases below run today against the Python reference: their fence is
the one the repository's marble test collects (Section 18.3).

A dip resets a count of samples:

<!-- case: pm-dip-resets-count; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 3
t:       0     15    30   45    60    75    90
value:   0.95  0.95  0.2  0.95  0.95  0.95  0.2
count:   1     2     .    1     2     .     .
phase:   PEND  PEND  OK   PEND  PEND  FIRE  OK
notify:  .     .     .    .     .     ●     ○
```

A duration counts time, not samples. The window opens at `t=5`; `t=33`
is 28 s later and waits, `t=40` is 35 s later and fires:

<!-- case: pm-duration-debounce; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 30s
t:       0    5     12    20    33    40    55
value:   0.2  0.95  0.95  0.95  0.95  0.95  0.2
count:   .    1     2     3     4     .     .
phase:   OK   PEND  PEND  PEND  PEND  FIRE  OK
notify:  .    .     .     .     .     ●     ○
```

An update exactly `d` after the window's first holds the debounce:

<!-- case: pm-duration-boundary; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 30s
t:       0     29    30
value:   0.95  0.95  0.95
count:   1     2     .
phase:   PEND  PEND  FIRE
notify:  .     .     ●
```

The threshold itself does not hold:

<!-- case: pm-threshold-is-strict; requires: phase-machine -->
```marble
check:   threshold 0.9
t:       0    15    30
value:   0.9  0.91  0.9
count:   .    .     .
phase:   OK   FIRE  OK
notify:  .    ●     ○
```

`resolve_debounce`: a blip is not a recovery:

<!-- case: pm-resolve-debounce; requires: phase-machine -->
```marble
check:   threshold 0.9, resolve_debounce 2
t:       0     15      30    45      60   75
value:   0.95  0.2     0.95  0.2     0.2  0.95
count:   .     1       .     1       .    .
phase:   FIRE  RESOLV  FIRE  RESOLV  OK   FIRE
notify:  ●     .       .     .       ○    ●
```

`max_gap`: after a silence the window restarts at 1. The third sample
comes 85 s after the second:

<!-- case: pm-max-gap-restarts-window; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 3, max_gap 30s
t:       0     15    100   115   130
value:   0.95  0.95  0.95  0.95  0.95
count:   1     2     1     2     .
phase:   PEND  PEND  PEND  PEND  FIRE
notify:  .     .     .     .     ●
```

A gap of exactly `max_gap` is not a gap:

<!-- case: pm-max-gap-boundary; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 3, max_gap 30s
t:       0     30    60
value:   0.95  0.95  0.95
count:   1     2     .
phase:   PEND  PEND  FIRE
notify:  .     .     ●
```

NaN is no sample: it neither counts nor breaks a window:

<!-- case: pm-nan-is-no-sample; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 3
t:       0     15    30    45    60    75
value:   0.95  NaN   0.95  NaN   0.95  0.2
count:   1     1     2     2     .     .
phase:   PEND  PEND  PEND  PEND  FIRE  OK
notify:  .     .     .     .     ●     ○
```

Each key has its own window. The alert is one per check: only the first
key to fire notifies.

<!-- case: pm-a-window-per-key; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 2
series:  a     b     a    b     a     b     a
t:       0     0     15   15    30    30    45
value:   0.95  0.95  0.2  0.95  0.95  0.95  0.95
count:   1     1     .    .     1     .     .
phase:   PEND  PEND  OK   FIRE  PEND  FIRE  FIRE
notify:  .     .     .    ●     .     .     .
```

`{"samples": 1}` decides exactly as no debounce does; it is a different
definition, so a different identity:

<!-- case: pm-debounce-one; requires: phase-machine -->
```marble
check:   threshold 0.9, debounce 1
t:       0    15    30    45   60
value:   0.2  0.95  0.95  0.2  0.95
count:   .    .     .     .    .
phase:   OK   FIRE  FIRE  OK   FIRE
notify:  .    ●     .     ○    ●
```

<!-- case: pm-no-debounce; requires: phase-machine -->
```marble
check:   threshold 0.9
t:       0    15    30    45   60
value:   0.2  0.95  0.95  0.2  0.95
count:   .    .     .     .    .
phase:   OK   FIRE  FIRE  OK   FIRE
notify:  .    ●     .     ○    ●
```

`direction` `"below"` is shown by `predict-linear-centred` and
`time-to-target` (Sections 9.6, 9.7); `none` at the condition by
`ratio-one-side-arrives` (Section 9.5).

### 10.5. The end of a key

When a key ends (Section 6.6) and its phase is not OK, the machine takes
the DROPPED edge to OK, recording the window it had open, if any. A key
that is OK ends with no decision.

The drop is a fact with a wall-clock `at`. The decision it causes is on
the check's clock, by the second rule of Section 5.6. Below, the drop is
written at wall time 5000 s; the shard's data time is 45 s, from the
watermark, and the key's last update was at 30 s. The decision's time is
`max(30, 45) = 45` s, and the 5000 appears nowhere in it.

<!-- case: pm-dropped-key; requires: canonical-form, select; of: tree-cpu-high -->
```marble-planned
def a:   __name__=cpu_usage job=api host=a
t:       0     15    30    45    5000
series:  a     a     a     WM    drop(a)
value:   0.95  0.95  0.95  .     .
count:   1     2     .     .     .
phase:   PEND  PEND  FIRE  FIRE  OK
notify:  .     .     ●     .     ○
at:      0     .     30    .     45
```

The `at:` row is the time of the decisions made at each column: PENDING
entered at 0, FIRED at 30, DROPPED at 45.

### 10.6. Alerts

A check reports **one alert**, or with `independent_by` one alert per
group: per combination of values of the listed labels among the root
stream's keys.

- Each name of `independent_by` MUST be in the root stream's key schema,
  or the schema is `series` (GRG0301). A key that lacks a listed label
  has the value `""` for it.
- An alert is FIRING while at least one key of its group is FIRING or
  RESOLVING, and OK otherwise.
- A change of an alert is a decision, recorded as a fact (`AlertChanged`)
  and handed to delivery as a notification.

### 10.7. The cause of a decision

Every decision names the kind of event that caused it:

| `cause` | The causing event |
|---|---|
| `sample` | a sample |
| `watermark` | time advance on the data clock |
| `tick` | time advance on the wall clock |
| `decision` | a decision of another check |
| `delivery` | a delivery fact or an acknowledgement |
| `series_dropped` | a series dropped: the end of a key, or an update of an aggregate or a join that lost it |
| `check_defined` | the check defined; the format keeps it, and no decision has it (Section 6.7) |
| `removed` | the check removed, or its name given another version: a closing |

`sample`, `watermark`, `tick`, `decision` and `delivery` take the edges
of Section 10.4. `series_dropped` takes DROPPED when the key ended, and
the edges of Section 10.4 when the drop left the key an update (Section
6.6). The first, the last
three, and their recording exist today; the rest are planned (Appendix
A.10). The time of a decision is that of Section 5.6: for the last three
causes it is never the wall-clock `at` of the fact.

## 11. Identity and versioning

### 11.1. Identity

A check's **version** is the first 16 hexadecimal digits, lowercase, of
the SHA-256 of its definition's canonical bytes (Section 7.4). Its
**identity** is `name@version`.

- A changed definition is a new identity: a new check, which starts from
  its initial state. The old identity's alerts are closed.
- Two definitions with the same canonical bytes are the same check.
  Formatting, key order and the spelling of a duration in a config file
  never reach the bytes, so they never change an identity.

The identity of `tree-cpu-high` is the SHA-256 of the 235 bytes shown in
Section 7.4, cut to 16 digits: `cpu_high@fbf49cfe58221b3e`. It can be
checked with any SHA-256 tool, without gregoreo.

### 11.2. References carry the version

A node that names another check (`decision`, `delivery`, and each
reference of `all_firing` and `any_firing`) holds that
check's version in `check_version`, and the version is part of the bytes
that are hashed. So a change of a check changes the identity of every
check that reads it, transitively: an identity covers everything that can
change what the check decides.

A cycle of references has no identity that satisfies it, which is the
same fact as Section 6.4's rule, seen from the hash.

### 11.3. Two numbers for what is decided

The hash covers a definition's parameters. It cannot see a change of the
code that evaluates them. Two numbers in the definition make such a
change visible:

- `semantics`, at the top: the **evaluation-semantics number** of
  everything that is not one operator: the evaluation model (Section 6),
  the time model (Section 5), the condition and the series phase machine
  (Section 10).
- `version`, in each node: the version of that operator's semantics
  (Section 9), numerics included (Section 14).

Rules:

- A release that changes what is decided for the same definition and the
  same events MUST raise the number that covers the change. A change that
  decides the same (a refactor, a comment, a faster algorithm with the
  same bits) keeps it.
- An implementation MUST refuse a definition whose `semantics` or node
  `version` it does not implement (GRG0106). It never evaluates one
  version's definition by another version's rules.
- The registry (Section 17) lists the current version of each.

Raising a node's `version` changes the identity of exactly the checks
that use that operator; raising `semantics` changes every identity. In
both cases each affected check is a new check, which judges from its new
definition on (Section 6.7). Its open alerts are closed, and each opens
again when the condition and the debounce say so. That is the honest
outcome of "what it decides has changed".

Not in the identity: the shape of evidence, the text of diagnostics, and
the limits of Section 12. Changing them changes no decision.

### 11.4. Replay must agree

A decision is a fact in the log. On replay, an implementation recomputes
each decision of each applied identity and compares it with the recorded
one. The replay begins a check at its definition, or at its section of a
snapshot, so it has the history of the run that recorded them.

- A difference quarantines the check at that event, by a fact
  (`CheckQuarantined`, with the error `DecisionMismatch`). The other
  checks go on deciding.
- There is no automatic re-arm. A quarantined check stays quarantined,
  with its open alerts quarantined, until its definition is replaced.

So Section 11.3 is not a courtesy: a release that changes a decision
without raising a number quarantines every check it touches at the next
start.

## 12. Limits and the cost model

### 12.1. Limits

A definition that breaks a limit MUST be refused at load, by the compiler
and by `ingest` alike.

| Limit | Value | Status | Code |
|---|---|---|---|
| a check's name | 1 to 255 UTF-8 bytes | decided | GRG0204 |
| `independent_by` | 1 to 8 names, each at most 255 UTF-8 bytes | decided | GRG0205 |
| labels of a series | at most 30, `__name__` counted | decided (at the gate) | |
| a debounce count | 1 to 4294967295 | decided | GRG0203 |
| a duration | 1 to 9223372036854775807 ms | decided | GRG0202 |
| `by`, `on` | 0 to 8 names, each at most 255 UTF-8 bytes | proposed | GRG0205 |
| `checks` of `all_firing`, `any_firing` | 2 to 8 references | proposed | GRG0208 |
| members of a matcher | 1 to 30 | proposed | GRG0206 |
| values of an `in` set | 2 to 64, each at most 255 UTF-8 bytes | proposed | GRG0206 |
| samples of a window (`samples`, `max_samples`) | at most 4096 | proposed | GRG0203 |
| depth of a tree (a leaf is depth 1) | at most 8 | proposed | GRG0501 |
| nodes of a tree | at most 32 | proposed | GRG0502 |
| state bound of a check | at most 16384 cells per key | proposed | GRG0503 |
| canonical bytes of a definition | at most 16384 | proposed | GRG0504 |
| nesting of objects and arrays in the bytes of a definition | at most 32 levels | proposed | GRG0505 |
| a number token | at most 32 characters | proposed | GRG0100 |

"Proposed" numbers are Appendix A.13. The depth and size limits are
checked before a tree is walked recursively (Section 15.1).

**The nesting of the bytes** is counted on the bytes, before any parser
sees them, so the count is the same whether or not they are JSON. Read
the bytes from left to right with a depth that starts at 0:

- outside a string, `{` and `[` add 1 to the depth, `}` and `]` take 1
  from it (not below 0), and `"` starts a string;
- inside a string, `\` and the byte after it are skipped, and `"` ends
  the string.

Bytes whose depth reaches 33 anywhere are refused (GRG0505). A valid
definition never nests deeper than 12 levels (a tree of depth 8 under
the definition, a matcher, an `in` object and its list), so the limit
refuses nothing a tree could mean. It is below the recursion limit of
common JSON parsers (128 in one widely used Rust parser, about 1000 in
Python's), so no parser decides what is too deep: without it, a matcher
value nested 200 levels deep would be a wrong type in one
implementation (GRG0103) and not JSON in another (GRG0100).

One limit is not this document's: a shard has at most 100,000 checks,
since each segment of its log begins with the definitions in force. A
larger config is refused by the store when it starts, not by a
diagnostic of Section 13.

### 12.2. The cost model

Every operator declares a **state bound per key** (Section 9), in
**cells** of 8 bytes: one integer or one float. Cells count what a
snapshot must hold, not an implementation's memory, so the number is the
same in Python and in Rust.

The **state bound of a check** is the sum, over the nodes of its tree, of
every per-key part of the node's bound, plus 4 cells for the series phase
machine (phase, the window's start and count, the previous update's
time):

| Operator | Cells per key |
|---|---|
| `select` | 0 |
| `sum`, `avg` | 2 per input key + 37 per output key |
| `count`, `min`, `max` | 2 per input key + 2 per output key |
| `increase`, `rate`, `predict_linear`, `time_to` | `2 * N` |
| `count_over` | `N + 1` (count window), `2 * N + 1` (duration window) |
| `ratio` | 5 |
| `ewma_band` | 3 |
| `absent` | 1 |
| `decision` | 2 |
| `delivery` | 3 |
| `all_firing`, `any_firing` | `n + 1`, `n` the number of references |

`N` is `samples` of a count window, or `max_samples` of a duration
window.

The bound is known from the definition alone, at load. A check whose
bound exceeds the budget of Section 12.1 MUST be refused (GRG0503). For
example `queue_deep` (Section 9.3) costs `0 + 2 + 37 + 4 = 43` cells, and
`tank_empty_soon` (Section 9.6) `0 + 2 * 4 + 4 = 12`.

<!-- case: refuse-over-state-budget; requires: canonical-form, select, increase, sum, ratio -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "two_long_windows",
    "input": {
      "op": "ratio",
      "version": 1,
      "numerator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "increase",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "errors_total"
            }
          },
          "window": {
            "samples": 4096
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "denominator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "increase",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "requests_total"
            }
          },
          "window": {
            "samples": 4096
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "on": [
        "service"
      ]
    },
    "direction": "above",
    "threshold": 0.01,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0503",
  "pointer": ""
}
```

Its bound is `2 * (2 * 4096 + 2 + 37) + 5 + 4 = 16471` cells, over
16384.

What the bound does not say is how many keys there are: that depends on
the data. The total state of a check is at most its bound times the
number of series its matchers select. A limit on a shard's series is a
decision outside this document (Appendix A.13); the compiler's data-aware
level reports the estimate (GRG0703).

**Work** is bounded with the state. An arrival costs O(1) at every
operator except `min` and `max` (O(log n) in the key's contributions) and
`predict_linear` and `time_to` (O(N), the window). A time advance costs
at most one step per contribution that leaves and one per key that emits.

## 13. Errors and diagnostics

### 13.1. Validation is analysis

A definition is a small program, and validating it is a compiler's job.
The config compiler is a pure library (no I/O) with a process of its own
around it; the canonical validator in `ingest` uses the same rules on
the canonical form (Sections 7.5 and 7.6).

- Validation MUST report **every** diagnostic of the set Section 13.4
  defines, not the first. That set is exact: two implementations report
  the same diagnostics for the same input.
- A definition with at least one diagnostic of severity `error` is
  refused. A refusal writes nothing and changes nothing.
- There are two levels. The **static** level needs no data: shape, types,
  keys, clocks, the graph, limits, the state bound. The **data-aware**
  level reads the shard's logs and writes nothing: matchers that match
  nothing, cost estimates, the backtest (Section 16.1). `ingest` runs
  only the static level.

### 13.2. A diagnostic

```json
{
  "code": "GRG0203",
  "severity": "error",
  "location": {
    "file": "checks/requests_burst.json",
    "pointer": "/input/window/samples"
  },
  "message": "a window of increase holds at least 2 samples, not 1",
  "hint": "one point has no growth to measure; use 2 or more",
  "reference": "gregoreo/facts/docs/check-language.md#94-increase-and-rate"
}
```

| Member | Meaning |
|---|---|
| `code` | stable: `GRG` and four digits. A code is never reused for another meaning. |
| `severity` | `error`, `warning` or `info` |
| `location.file` | the config file, or `null` when the input was canonical bytes |
| `location.pointer` | a JSON Pointer into the definition; `""` is the whole definition |
| `message` | what is wrong, for a person. Its text is not a contract. |
| `hint` | how to fix it, or `null` |
| `reference` | where the rule is stated |

The code, the severity and the pointer are the contract; two
implementations MUST agree on them (Section 14.4). With several
definitions (a config), the pointer starts with the definition's index:
`/1/input/check`.

### 13.3. The codes

| Code | Severity | Meaning |
|---|---|---|
| GRG0100 | error | not UTF-8, or with a byte order mark; not JSON; a key twice in one object; a lone surrogate in a string; a number token that is too long, whose value is not finite, or that has a digit other than `0` and the value zero |
| GRG0101 | error | an unknown key |
| GRG0102 | error | a required key is missing |
| GRG0103 | error | a value of the wrong JSON type, a float token where an integer is required included |
| GRG0104 | error | an unknown check `type` |
| GRG0105 | error | an unknown operator |
| GRG0106 | error | a `semantics` or operator `version` this implementation does not have |
| GRG0107 | error | bytes that are not canonical (Section 7.5) |
| GRG0201 | error | a number written as a negative zero (Section 7.3) |
| GRG0202 | error | a duration out of range |
| GRG0203 | error | a count out of range |
| GRG0204 | error | a check name that is empty or too long |
| GRG0205 | error | a list of label names that is unsorted, repeats a name, is too long, or names a label never stored |
| GRG0206 | error | a matcher that is empty or too large, or an `in` set that is unsorted, repeats a value, has fewer than 2 or too many values, or a label never stored |
| GRG0207 | error | a parameter outside its domain |
| GRG0208 | error | a list of check references that is too short or too long, is unsorted, or repeats a reference |
| GRG0301 | error | a label name the input's key schema lacks |
| GRG0302 | error | a side of a join whose key schema is not `on`; a check named by `all_firing` or `any_firing` whose key schema is not the first's |
| GRG0303 | error | streams on different clocks in one operator |
| GRG0401 | error | a reference to a check the config does not have |
| GRG0402 | error | a cycle in the check graph |
| GRG0403 | error | a `check_version` that is not the named check's version |
| GRG0404 | error | two checks with one name |
| GRG0501 | error | a tree too deep |
| GRG0502 | error | a tree with too many nodes |
| GRG0503 | error | a state bound over the budget |
| GRG0504 | error | a definition too large |
| GRG0505 | error | bytes nested too deep |
| GRG0601 | warning | `increase` or `rate` over an aggregation |
| GRG0602 | warning | a count debounce on a stream driven by time advance |
| GRG0603 | warning | a condition that can never hold |
| GRG0604 | warning | planned, reported by no stage yet: an `all_firing` or `any_firing` that reads a check whose severity is not `silent`, so one cause notifies twice |
| GRG0701 | warning | a matcher that matches no series (data-aware) |
| GRG0702 | warning | a duration window that `max_samples` truncated in the data read (data-aware) |
| GRG0703 | info | the estimated state of a check (data-aware) |

A diagnostic output for pull requests (SARIF) and the process's exit
codes are the compiler's own and outside this document.

### 13.4. Where a diagnostic points, and which are reported

**The pointer.** Each code has one rule for its pointer. A member of an
object is named by the object's pointer and the key, with `~` and `/` in
a key escaped as RFC 6901 says. With a config of several definitions,
every pointer starts with the definition's index in the list.

| Code | The pointer names |
|---|---|
| GRG0100, GRG0107, GRG0502, GRG0503, GRG0504, GRG0505 | the whole definition: `""` (in a config, `/<index>`) |
| GRG0101 | the unknown member |
| GRG0102 | the object's pointer and the missing key. It names where the member belongs, so it does not resolve in the input |
| GRG0103, GRG0201, GRG0202, GRG0203, GRG0204, GRG0207 | the value |
| GRG0104 | `/type` |
| GRG0105 | the node's `op` |
| GRG0106 | `/semantics`, or the node's `version` |
| GRG0205 | the list, for a rule about the list (not sorted, too many names, empty where one is required); the element, for a rule about one name (the second of two equal names, a name too long, a label never stored) |
| GRG0206 | the matcher, when it is empty or has too many members; the member, for a label never stored or a value that is empty or too long; the `in` list, when it is not sorted or has too few or too many values; the element, for the second of two equal values or a value that is empty or too long |
| GRG0301 | the element of `by`, `on` or `independent_by` that names the label |
| GRG0208 | the list, when it is not in ascending order or has too few or too many references; the element, for the second of two equal references |
| GRG0302 | the side: the `numerator` or `denominator` node; in `checks`, each reference whose check has a key schema other than that of the first reference's check |
| GRG0303 | the operator node whose inputs differ |
| GRG0401 | the `check` of the reference: the referring node's, or that of the element of `checks` |
| GRG0402 | the `check` of one reference: among the checks on the cycle, the one whose name comes first (code points), and in it the first reference into the cycle, in the order `input`, `numerator`, `denominator`, and the references of one `checks` list in the list's order |
| GRG0403 | the `check_version` of the reference: the referring node's, or that of the element of `checks` |
| GRG0404 | the `name` of every definition after the first with that name, in list order |
| GRG0501 | each node at depth one more than the limit |
| GRG0601 | the `increase` or `rate` node |
| GRG0602 | `/debounce` or `/resolve_debounce` |
| GRG0603 | `/threshold` |
| GRG0604 | the `check` of the element of `checks` |
| GRG0701 | the matcher |
| GRG0702 | the window |
| GRG0703 | the whole definition |

**The set.** Validation runs in stages, and the stages are **global**:
each runs over the whole input, which is one definition or, for a
config, all its definitions together (Section 7.5).

- Within a stage, every definition is checked, and every diagnostic of
  that stage is reported.
- A stage runs only when no stage before it reported an error, for any
  definition of the input.

So the diagnostics of one input all come from one stage (warnings and
information aside, which need an input with no error). One mistake
gives one diagnostic, the set does not depend on how an implementation
walks a tree or a list, and a rule is never applied to a config of which
a part could not be read: a reference to a check whose bytes were
refused is not called a reference to nothing.

1. **Bytes,** for the bytes of each definition. In this order: GRG0504
   (size), GRG0505 (nesting, Section 12.1), GRG0100 (the encoding, then
   everything else GRG0100 names). The first that applies is the only
   diagnostic of that definition.
2. **Structure.** GRG0501 and GRG0502, counted while reading. What is
   counted is told by position alone, since no object's shape is known
   yet: a node is an object that is the value of a member `input`,
   `numerator` or `denominator` of the definition or of a node.
3. **Shape, object by object,** from the top, in two parts.
   - **What the object is.** A definition is told by `type` and then
     `semantics`; a node by `op` and then `version`. They are checked
     first, in that order: the key missing (GRG0102), a value of the
     wrong JSON type (GRG0103) or a negative-zero token (GRG0201), a
     `type`, an operator or a number this implementation does not have
     (GRG0104, GRG0105, GRG0106). The first of these that applies is
     the **only** diagnostic of the object: until it is known what an
     object is, it is not known which members it may have, so none of
     its other members is checked.
   - **Its members.** Otherwise: GRG0101, GRG0102 and GRG0103 for the
     object's own members, and GRG0201 for each member that may be a
     number and is a negative-zero token (in place of GRG0103, whatever
     the kind of number). All that apply to one object are reported
     together. An object that is not a definition or a node (a window,
     a debounce, a matcher, a check reference) has only this part.

   An object with any diagnostic of this stage is **failed**: nothing
   inside it is validated. The objects beside it are.
4. **Values.** GRG0202 to GRG0208 for the members of every object, all
   that apply.
5. **The graph,** over the whole config: GRG0404; GRG0401 for a
   reference to a name the config lacks; GRG0402 once for each cycle;
   GRG0403 for a reference that is neither GRG0401 nor on a cycle. A
   reference on a cycle never has a version that matches (Section 11.2),
   so a cycle is reported as GRG0402 alone. A reference to a name that
   two or more definitions have (GRG0404) has no one target: it gets no
   diagnostic of its own, and it is not an edge of the graph when cycles
   are looked for. This stage needs only names and versions, which the
   stages before it settled; it needs no key schema and no clock.
6. **Kinds.** GRG0301, GRG0302 and GRG0303, with key schemas and clocks
   computed leaves first, the checks in topological order (Section 6.4).
   The graph stage comes first because a `decision`, a `delivery`, an
   `all_firing` or an `any_firing` node takes its key schema and its
   clock from the checks it names (Sections 9.11, 9.14): after that
   stage, every reference has exactly one target, and no cycle.

   A node with a diagnostic of this stage has no key schema and no
   clock, and what would need them is **not checked**:
   - a node is checked only when no node beneath it has a diagnostic of
     this stage;
   - the `independent_by` of a definition (which is not a node) is
     checked only when no node of its tree has one;
   - a `decision`, a `delivery`, an `all_firing` or an `any_firing`
     node is checked, and has a key schema and a clock, only when no
     definition it names has a diagnostic of this stage; otherwise it
     counts as a node with one, though none is reported at it.

   So one mistake of kind gives one diagnostic, at the lowest node where
   the kinds do not fit, and nothing above it or reading it adds
   another.
7. **Cost.** GRG0503.
8. **Canonical bytes.** GRG0107, for each definition whose bytes are not
   its canonical bytes. The canonical validator only: the compiler has
   no such stage, and applies GRG0504 here, to the bytes it produces
   (Section 7.6).
9. **Warnings and information** (GRG06xx, GRG07xx), when no stage
   reported an error. Each warning has a closed list of what triggers it
   (Section 13.6).

**No stage reads what a later stage establishes.** What each needs, and
where it was settled:

| Stage | Needs | Settled by |
|---|---|---|
| 2, structure | which objects are nodes | position alone, stated in the stage |
| 3, shape | nothing but the object | |
| 4, values | each object's operator and members | 3 |
| 5, the graph | every definition's `name`; each reference's `check` and `check_version`; each definition's version, a hash of its value | 3 and 4: a `name` that is missing or not a string failed stage 3, one that is empty or too long failed stage 4 |
| 6, kinds | each named check's `independent_by` and clock; one target for each reference, and no cycle | 5; within the stage, the guard above |
| 7, cost | every operator and window | 3 and 4 |
| 8, canonical bytes | a valid value | 1 to 7 |
| 9, warnings | a valid config | 1 to 8 |

### 13.5. Refusals

Each case below is a definition that MUST be refused, with the error it
MUST report. Section 8 and Section 12.2 hold three more.

<!-- case: refuse-unknown-key; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "treshold": 0.9,
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0101",
  "pointer": "/treshold"
}
```

<!-- case: refuse-missing-direction; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0102",
  "pointer": "/direction"
}
```

<!-- case: refuse-threshold-as-string; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": "0.9",
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0103",
  "pointer": "/threshold"
}
```

<!-- case: refuse-removed-check-type; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "n_of_m",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0104",
  "pointer": "/type"
}
```

<!-- case: refuse-unknown-operator; requires: canonical-form -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "holt_winters",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0105",
  "pointer": "/input/op"
}
```

<!-- case: refuse-unknown-operator-version; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 2,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0106",
  "pointer": "/input/version"
}
```

The bytes of the next case are a valid definition written with a space
after one colon, so they are not canonical:

<!-- case: refuse-bytes-not-canonical; requires: canonical-form, select -->
```refuse
{
  "bytes": "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"matcher\":{\"__name__\":\"cpu_usage\"},\"op\":\"select\",\"version\":1},\"max_gap\":null,\"name\":\"cpu_hot\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\": 0.9,\"type\":\"threshold\"}",
  "code": "GRG0107",
  "pointer": ""
}
```

<!-- case: refuse-zero-duration; requires: canonical-form, select, sum -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "queue_deep",
    "input": {
      "op": "sum",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "queue_depth"
        }
      },
      "by": [
        "service"
      ],
      "stale_after": 0
    },
    "direction": "above",
    "threshold": 13.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0202",
  "pointer": "/input/stale_after"
}
```

<!-- case: refuse-window-of-one-sample; requires: canonical-form, select, increase -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "requests_burst",
    "input": {
      "op": "increase",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "http_requests_total"
        }
      },
      "window": {
        "samples": 1
      }
    },
    "direction": "above",
    "threshold": 20.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0203",
  "pointer": "/input/window/samples"
}
```

<!-- case: refuse-empty-name; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0204",
  "pointer": "/name"
}
```

<!-- case: refuse-unsorted-label-names; requires: canonical-form, select, sum -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "queue_deep",
    "input": {
      "op": "sum",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "queue_depth"
        }
      },
      "by": [
        "service",
        "cluster"
      ],
      "stale_after": 60000
    },
    "direction": "above",
    "threshold": 13.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0205",
  "pointer": "/input/by"
}
```

<!-- case: refuse-in-set-of-one; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage",
        "job": {
          "in": [
            "api"
          ]
        }
      }
    },
    "direction": "above",
    "threshold": 0.9,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0206",
  "pointer": "/input/matcher/job/in"
}
```

<!-- case: refuse-alpha-out-of-domain; requires: canonical-form, select, ewma_band -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "latency_anomaly",
    "input": {
      "op": "ewma_band",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "latency_ms"
        }
      },
      "alpha": 1.5,
      "min_samples": 2
    },
    "direction": "above",
    "threshold": 2.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0207",
  "pointer": "/input/alpha"
}
```

A count written as a float token is the wrong type, whatever its value:

<!-- case: refuse-count-as-float-token; requires: canonical-form, select, increase -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "requests_burst",
    "input": {
      "op": "increase",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "http_requests_total"
        }
      },
      "window": {
        "samples": 4.0
      }
    },
    "direction": "above",
    "threshold": 20.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0103",
  "pointer": "/input/window/samples"
}
```

A float written as an integer token has a value, but its bytes are not
canonical (the canonical form is `13.0`):

<!-- case: refuse-float-as-integer-token; requires: canonical-form, select, sum -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "queue_deep",
    "input": {
      "op": "sum",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "queue_depth"
        }
      },
      "by": [
        "service"
      ],
      "stale_after": 60000
    },
    "direction": "above",
    "threshold": 13,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0107",
  "pointer": ""
}
```

<!-- case: refuse-negative-zero; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": -0.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0201",
  "pointer": "/threshold"
}
```

Negative zero is a spelling (Section 7.3). The integer token `-0` is
one, whether a parser reads it as the integer 0 or as the float -0.0:

<!-- case: refuse-negative-zero-integer-token; requires: canonical-form, select -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high",
    "input": {
      "op": "select",
      "version": 1,
      "matcher": {
        "__name__": "cpu_usage"
      }
    },
    "direction": "above",
    "threshold": -0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0201",
  "pointer": "/threshold"
}
```

Bytes nested 33 levels deep: three objects, and 30 lists as the value of
a matcher's label. They are refused by the count of Section 12.1, before
a parser reads them; one level less, and the same input would be a value
of the wrong type (GRG0103 at `/input/matcher/job`).

<!-- case: refuse-bytes-nested-too-deep; requires: canonical-form, select -->
```refuse
{
  "bytes": "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"matcher\":{\"__name__\":\"cpu_usage\",\"job\":[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]},\"op\":\"select\",\"version\":1},\"max_gap\":null,\"name\":\"cpu_hot\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\":0.9,\"type\":\"threshold\"}",
  "code": "GRG0505",
  "pointer": ""
}
```

A second aggregation cannot group by a label the first one dropped:

<!-- case: refuse-by-a-label-the-key-lacks; requires: canonical-form, select, sum, max -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "queue_deep",
    "input": {
      "op": "max",
      "version": 1,
      "input": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "queue_depth"
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "by": [
        "cluster"
      ],
      "stale_after": 60000
    },
    "direction": "above",
    "threshold": 13.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0301",
  "pointer": "/input/by/0"
}
```

A side of a join that is still keyed by series:

<!-- case: refuse-join-side-not-on-key; requires: canonical-form, select, sum, ratio -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "error_share",
    "input": {
      "op": "ratio",
      "version": 1,
      "numerator": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "errors"
        }
      },
      "denominator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "requests"
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "on": [
        "service"
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0302",
  "pointer": "/input/numerator"
}
```

A check that reads a check the config does not have:

<!-- case: refuse-unknown-check; requires: canonical-form, decision -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot_long",
      "input": {
        "op": "decision",
        "version": 1,
        "check": "cpu_hot",
        "check_version": "0000000000000000"
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0401",
  "pointer": "/0/input/check"
}
```

The same mistake inside a join. The graph stage reports GRG0401, so
the kinds stage does not run (Section 13.4): the join is never asked
whether its sides fit. The config has exactly one diagnostic:

<!-- case: refuse-unknown-check-inside-join; requires: canonical-form, select, sum, decision, ratio -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "hot_per_cpu",
      "input": {
        "op": "ratio",
        "version": 1,
        "numerator": {
          "op": "decision",
          "version": 1,
          "check": "cpu_hot",
          "check_version": "0000000000000000"
        },
        "denominator": {
          "op": "sum",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "cpu_count"
            }
          },
          "by": [],
          "stale_after": 60000
        },
        "on": []
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0401",
  "pointer": "/0/input/numerator/check"
}
```

`all_firing` and `any_firing` take at least two checks. One check alone
is `decision`:

<!-- case: refuse-all-firing-of-one-check; requires: canonical-form, all_firing -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "hot_alone",
    "input": {
      "op": "all_firing",
      "version": 1,
      "checks": [
        {
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        }
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0208",
  "pointer": "/input/checks"
}
```

The same check twice; the second is the one reported:

<!-- case: refuse-all-firing-duplicate; requires: canonical-form, all_firing -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "hot_and_hot",
    "input": {
      "op": "all_firing",
      "version": 1,
      "checks": [
        {
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        },
        {
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        }
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0208",
  "pointer": "/input/checks/1"
}
```

`tree-hot-and-deep` (Section 9.14) with its two checks the other way
round. The list is not sorted for its author, so there is no second
spelling of that check, and no second identity:

<!-- case: refuse-all-firing-unsorted; requires: canonical-form, all_firing -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "hot_and_deep",
    "input": {
      "op": "all_firing",
      "version": 1,
      "checks": [
        {
          "check": "queue_deep",
          "check_version": "74b480986df0d016"
        },
        {
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        }
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0208",
  "pointer": "/input/checks"
}
```

The order is that of the canonical bytes, not of the names. The two
references below are in order by name (`a`, then `a b`). Their bytes
are `{"check":"a","check_version":...` and `{"check":"a b","check_...`:
they agree up to `{"check":"a`, and then the first has the closing quote
(0x22) where the second has a space (0x20). The second is the lesser,
so the list is not in ascending order:

<!-- case: refuse-all-firing-order-is-by-bytes; requires: canonical-form, all_firing -->
```refuse
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "both",
    "input": {
      "op": "all_firing",
      "version": 1,
      "checks": [
        {
          "check": "a",
          "check_version": "0000000000000000"
        },
        {
          "check": "a b",
          "check_version": "0000000000000000"
        }
      ]
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0208",
  "pointer": "/input/checks"
}
```

One of two named checks is not in the config. The values stage is
clean (two references, in order), and the graph stage reports the
reference:

<!-- case: refuse-any-firing-unknown-check; requires: canonical-form, select, any_firing -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot",
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "threshold": 0.9,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    },
    {
      "type": "threshold",
      "semantics": 1,
      "name": "hot_or_full",
      "input": {
        "op": "any_firing",
        "version": 1,
        "checks": [
          {
            "check": "cpu_hot",
            "check_version": "d988008189fba5c4"
          },
          {
            "check": "disk_full",
            "check_version": "0000000000000000"
          }
        ]
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0401",
  "pointer": "/1/input/checks/1/check"
}
```

A check that reads itself:

<!-- case: refuse-check-reads-itself; requires: canonical-form, decision -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "loop",
      "input": {
        "op": "decision",
        "version": 1,
        "check": "loop",
        "check_version": "0000000000000000"
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0402",
  "pointer": "/0/input/check"
}
```

A reference whose version is not the named check's (`cpu_hot` is
`tree-cpu-hot` of Section 9.12):

<!-- case: refuse-stale-check-version; requires: canonical-form, select, decision -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot",
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "threshold": 0.9,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    },
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot_long",
      "input": {
        "op": "decision",
        "version": 1,
        "check": "cpu_hot",
        "check_version": "0000000000000000"
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0403",
  "pointer": "/1/input/check_version"
}
```

A join of a wall-clock stream with a data-clock one. Both sides have
the key `[]`, so only the clocks differ:

<!-- case: refuse-join-across-clocks; requires: canonical-form, select, sum, delivery, ratio -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot",
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "threshold": 0.9,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    },
    {
      "type": "threshold",
      "semantics": 1,
      "name": "wait_per_cpu",
      "input": {
        "op": "ratio",
        "version": 1,
        "numerator": {
          "op": "delivery",
          "version": 1,
          "check": "cpu_hot",
          "check_version": "d988008189fba5c4"
        },
        "denominator": {
          "op": "sum",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "cpu_usage"
            }
          },
          "by": [],
          "stale_after": 60000
        },
        "on": []
      },
      "direction": "above",
      "threshold": 1.0,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0303",
  "pointer": "/1/input"
}
```

One join inside another. The inner join's sides are on two clocks, so
it has no clock of its own. The outer join, which would need one to
compare with its other side, is not checked (Section 13.4, the kinds
stage): the config has exactly one diagnostic, at the inner join.

<!-- case: refuse-nested-join-across-clocks; requires: canonical-form, select, sum, delivery, ratio -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot",
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "threshold": 0.9,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    },
    {
      "type": "threshold",
      "semantics": 1,
      "name": "wait_per_cpu_per_host",
      "input": {
        "op": "ratio",
        "version": 1,
        "numerator": {
          "op": "ratio",
          "version": 1,
          "numerator": {
            "op": "delivery",
            "version": 1,
            "check": "cpu_hot",
            "check_version": "d988008189fba5c4"
          },
          "denominator": {
            "op": "sum",
            "version": 1,
            "input": {
              "op": "select",
              "version": 1,
              "matcher": {
                "__name__": "cpu_count"
              }
            },
            "by": [],
            "stale_after": 60000
          },
          "on": []
        },
        "denominator": {
          "op": "sum",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "host_count"
            }
          },
          "by": [],
          "stale_after": 60000
        },
        "on": []
      },
      "direction": "above",
      "threshold": 1.0,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0303",
  "pointer": "/1/input/numerator"
}
```

A check that reads a check whose kinds do not fit. `error_share` is the
definition of `refuse-join-side-not-on-key`, with its GRG0302. The
second definition reads it through `decision`, with the right version
(`0404ec040f2ef698`, the hash of the first definition's canonical bytes), so
the graph stage is clean. In the kinds stage the `decision` node has
no key schema and no clock to take from a definition that has none
settled: it is not checked, and neither is the join above it (Section
13.4). The config has exactly one diagnostic, the first definition's:

<!-- case: refuse-reads-check-with-kind-error; requires: canonical-form, select, sum, decision, ratio -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "error_share",
      "input": {
        "op": "ratio",
        "version": 1,
        "numerator": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "errors"
          }
        },
        "denominator": {
          "op": "sum",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "requests"
            }
          },
          "by": [
            "service"
          ],
          "stale_after": 60000
        },
        "on": [
          "service"
        ]
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    },
    {
      "type": "threshold",
      "semantics": 1,
      "name": "error_share_per_cpu",
      "input": {
        "op": "ratio",
        "version": 1,
        "numerator": {
          "op": "decision",
          "version": 1,
          "check": "error_share",
          "check_version": "0404ec040f2ef698"
        },
        "denominator": {
          "op": "sum",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "cpu_count"
            }
          },
          "by": [],
          "stale_after": 60000
        },
        "on": []
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0302",
  "pointer": "/0/input/numerator"
}
```

The stages are global (Section 13.4). In the config below, the second
definition is given as its bytes, the 33 levels of
`refuse-bytes-nested-too-deep`, and fails stage 1. The first reads
`cpu_hot`, which is therefore never parsed and has no name; but no later
stage runs, so the reference is not reported as GRG0401. The config has
exactly one diagnostic:

<!-- case: refuse-config-with-unreadable-definition; requires: canonical-form, select, decision -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot_long",
      "input": {
        "op": "decision",
        "version": 1,
        "check": "cpu_hot",
        "check_version": "d988008189fba5c4"
      },
      "direction": "above",
      "threshold": 0.5,
      "debounce": {
        "ms": 30000
      },
      "resolve_debounce": null,
      "max_gap": null
    },
    "{\"debounce\":null,\"direction\":\"above\",\"input\":{\"matcher\":{\"__name__\":\"cpu_usage\",\"job\":[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]},\"op\":\"select\",\"version\":1},\"max_gap\":null,\"name\":\"cpu_hot\",\"resolve_debounce\":null,\"semantics\":1,\"threshold\":0.9,\"type\":\"threshold\"}"
  ],
  "code": "GRG0505",
  "pointer": "/1"
}
```

Two checks with one name; the second is the one reported:

<!-- case: refuse-duplicate-check-name; requires: canonical-form, select -->
```refuse
{
  "definitions": [
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot",
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "threshold": 0.9,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    },
    {
      "type": "threshold",
      "semantics": 1,
      "name": "cpu_hot",
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "threshold": 0.95,
      "debounce": null,
      "resolve_debounce": null,
      "max_gap": null
    }
  ],
  "code": "GRG0404",
  "pointer": "/1/name"
}
```

GRG0100 and the limits GRG0501, GRG0502 and GRG0504 have no case written
out here: the inputs of GRG0100 are not JSON values, and the others are
too large for a page. Section 18.7 says how they are covered.

### 13.6. Warnings

A warning is part of the set two implementations MUST agree on (Section
14.4), so each has a **closed list** of what triggers it. A definition
that a reader can see is just as wrong, but that is not on the list,
carries no warning; a new trigger is a change of this document.

**GRG0601**, once for each node whose `op` is `increase` or `rate` and
whose `input` is a node whose `op` is `sum`, `count`, `min`, `max` or
`avg`. Only the direct input counts: an aggregation further down, under
another operator, does not trigger it.

**GRG0602**, for `debounce` and separately for `resolve_debounce`, when
it has the count form (`{"samples": n}`, any `n`) and the root of the
tree is **driven by time advance**. A node is driven by time advance
when:

| The node's `op` | It is driven by time advance |
|---|---|
| `absent`, `decision`, `delivery`, `all_firing`, `any_firing` | always |
| `select` | never |
| `ratio` | when its `numerator` or its `denominator` is |
| any other | when its `input` is |

An aggregation over samples is not on the list, though it emits on a
time advance that makes a contribution stale.

**GRG0603**, when the root of the tree and the condition are one of:

| The root's `op` | `direction` `"above"` and | `direction` `"below"` and |
|---|---|---|
| `count_over`, with a window of `N` (`samples`, or `max_samples`) | `threshold >= N` | `threshold <= 0` |
| `absent`, `decision`, `all_firing`, `any_firing` | `threshold >= 1` | `threshold <= 0` |
| `count` | | `threshold <= 1` |
| `delivery` | | `threshold <= 0` |

Each row follows from the values the operator can emit: `0` to `N`,
`0` or `1`, `1` and up, `0` and up.

**GRG0604** is planned and has no trigger yet: no implementation of
this version reports it. It is for an `all_firing` or `any_firing` that
names a check whose severity is not `silent`, so that one cause sends
two notifications. Its message will read "`<check>` has the severity
`<severity>`, so it notifies on its own; an alert of `<this check>`
will notify a second time". A check's severity is declared outside its
definition (Appendix A.19), and neither that declaration nor the fact
that holds it is designed yet. So the trigger cannot be evaluated from
a config of definitions, which is all a case of this document can
state, and the code has no case. It is reserved here so that the number
is not given to something else.

Each case below is a definition that is accepted, with the warning it
MUST carry. Every `tree` case of this document is a case of the
opposite: it MUST be accepted with no warning (Section 18.5). Three of
them stand just outside a list: `tree-requests-burst-total` and
`tree-cpu-high-5-of-5` below, and `tree-queue-deep-long` (Section 9.12),
a duration debounce over `decision`.

`increase` over a sum: a reset of one series is invisible in the sum.

<!-- case: warn-increase-over-aggregation; requires: canonical-form, select, sum, increase -->
```warn
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "requests_burst",
    "input": {
      "op": "increase",
      "version": 1,
      "input": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "http_requests_total"
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 60000
      },
      "window": {
        "samples": 4
      }
    },
    "direction": "above",
    "threshold": 20.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0601",
  "pointer": "/input"
}
```

The other way round carries no warning: the growth of each series, then
their sum.

<!-- case: tree-requests-burst-total; requires: canonical-form, select, increase, sum -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "requests_burst_total",
    "input": {
      "op": "sum",
      "version": 1,
      "input": {
        "op": "increase",
        "version": 1,
        "input": {
          "op": "select",
          "version": 1,
          "matcher": {
            "__name__": "http_requests_total"
          }
        },
        "window": {
          "samples": 4
        }
      },
      "by": [
        "service"
      ],
      "stale_after": 60000
    },
    "direction": "above",
    "threshold": 20.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "requests_burst_total@e6654610d8ff9371"
}
```

A count debounce over `absent`, whose `1` is emitted by time advance:

<!-- case: warn-count-debounce-on-time-advance; requires: canonical-form, select, absent -->
```warn
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "heartbeat_lost",
    "input": {
      "op": "absent",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "heartbeat"
        }
      },
      "after": 30000
    },
    "direction": "above",
    "threshold": 0.5,
    "debounce": {
      "samples": 3
    },
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0602",
  "pointer": "/debounce"
}
```

More than 5 of the last 5 can never be:

<!-- case: warn-condition-never-holds; requires: canonical-form, select, count_over -->
```warn
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_mostly_high",
    "input": {
      "op": "count_over",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "level": 0.9,
      "window": {
        "samples": 5
      }
    },
    "direction": "above",
    "threshold": 5.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "code": "GRG0603",
  "pointer": "/threshold"
}
```

More than 4 of the last 5 is all 5, which can be: no warning.

<!-- case: tree-cpu-high-5-of-5; requires: canonical-form, select, count_over -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_high_5_of_5",
    "input": {
      "op": "count_over",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "cpu_usage"
        }
      },
      "direction": "above",
      "level": 0.9,
      "window": {
        "samples": 5
      }
    },
    "direction": "above",
    "threshold": 4.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "cpu_high_5_of_5@b83ff8a42fd425fe"
}
```

## 14. Determinism and floating point

### 14.1. Operations

- A value is an IEEE 754 binary64 number. Every arithmetic operation
  written `fl(...)` in this document is one IEEE operation, rounded to
  nearest, ties to even.
- Operations are performed **in the order written**. An implementation
  MUST NOT reassociate, MUST NOT contract a multiplication and an
  addition into a fused multiply-add, and MUST NOT compute in a wider
  format and round later.
- The only operations of this version are addition, subtraction,
  multiplication, division, square root (correctly rounded), comparison,
  and conversion from an integer. There is no `exp`, `log`, `pow` or
  trigonometric function: they are not correctly rounded on every
  platform, so two implementations could differ in the last bit.
- `float(i)` of an integer `i` is exact when `|i| <= 2^53`, and otherwise
  rounded once, to nearest, ties to even.
- Times, durations and counts are integers, and arithmetic on them is
  exact: an implementation computes `T - t > stale_after` as on
  mathematical integers, without overflow.

### 14.2. Exact sums

Wherever this document says "exact sum" (`sum`, `avg`, `increase`, the
sums of the linear fit), the result is defined as:

> the sum of the terms as real numbers, rounded once to the nearest
> float, ties to even.

- The result does not depend on the order of the terms, or on which
  terms were added and removed before. A zero sum is `+0.0`.
- A sum of finite terms whose magnitude is too large for a float rounds
  to an infinity, as IEEE 754 rounds any real number.
- **A term that is not finite gives no value.** If any term is an
  infinity or a NaN, the operator emits `none` for that key, and its
  evidence counts the terms that are not finite (`non_finite`). There is
  no sum with an infinity in it, so the order of terms can never matter.
  When the term leaves, the sum of the rest is exact again.
- The accumulator of no terms holds `0`. No operator emits it: each says
  what it emits for no terms.

**Why not a running float.** "Subtract the old contribution, add the
new" on a float depends on history. After a contribution of `1e300`
enters a sum of small values and leaves again, `fl(fl(s + 1e300) -
1e300)` is `0`: the small values are gone for good, and one hostile
sample has broken the aggregate until restart. And two runs that reach
the same contributions by different paths (a backtest starting later, a
restart from a snapshot) would hold different sums,
and decide differently.

**How it stays O(1).** Every finite float is a whole multiple of
`2^-1074`. An accumulator that holds the sum as an integer count of that
unit adds and removes a term exactly; the output is that integer rounded
once. The integer needs 2163 bits for any sum of up to `2^64` floats: 34
cells. One more cell counts the terms that are not finite, which are
kept out of the integer. Those are the `sum` and `nf` fields of Section
9.3. The Python reference uses its built-in integers; the Rust port a
fixed array of 34 words.

An implementation MAY compute an exact sum any other way that gives the
same bits.

### 14.3. NaN and the infinities

- **NaN is never a value.** A sample whose value is NaN is dropped by
  `select`. An operation whose result is NaN gives `none`. No stream, no
  state and no decision ever holds a NaN.
- **An infinity is a value.** It is compared and divided as IEEE 754
  says, and `min` and `max` take it as the extreme. `time_to` uses
  positive infinity to say "never". It is not a term: an exact sum with
  an infinity among its terms has no value (Section 14.2), and neither
  has a window of `increase` that holds one (Section 9.4).
- **Zero has a sign only where a rule gives it one.** Every zero this
  document produces by a rule is `+0.0`: an exact sum, `time_to`'s "now",
  a count. `min` and `max` return one of their contributions, chosen by
  the rule of Section 9.3. Elsewhere the sign is the one the IEEE
  operation gives.
- **State stays usable.** `ewma_band` does not absorb a value that is
  not finite, nor one that would make its state not finite (Section
  9.8). The other operators keep points as they arrived, so a point that
  leaves a window takes its effect with it.
- A parameter of a definition is always finite (GRG0100) and never
  negative zero (GRG0201).

### 14.4. What two implementations must agree on

A differential test between the Python reference and the Rust port,
given the same definitions and the same log, MUST find the same:

1. canonical bytes and identity of every definition;
2. diagnostics: for every input, the same set of `(code, severity,
   pointer)`, which Section 13.4 determines; the message and hint text
   is not compared;
3. updates of every node: key, time and value, the value compared as 64
   bits (so `0.1 + 0.2` and `0.3` differ);
4. state of every node and of the series phase machine, as a snapshot holds it;
5. decisions: which, at which event, with which window and cause, in the
   same order;
6. evidence: every value in it.

It does not compare time taken, memory used, or the layout of state in
memory.

## 15. Security considerations

A definition comes from a shard's config; samples come from whoever can
write to the shard. Both are untrusted input to the single process that
must not stop: `ingest`.

### 15.1. Resource exhaustion

- **State** is bounded per key at load (Section 12.2), and a check over
  budget is refused before it runs. The number of keys is bounded by the
  shard's series, which the gate controls.
- **Work** per event is bounded with the state (Section 12.2). No
  operator loops over anything but its own window or its own key's
  contributions.
- **Parsing** is bounded before recursion: the size of the bytes and
  their nesting are checked on the bytes, before a parser runs; the
  length of a number token, the depth and the number of nodes (Section
  12.1) while reading. So bytes nested eight thousand levels deep are
  refused by a counter (GRG0505), not by a stack overflow, and not by
  whichever limit a JSON library happens to have.
- **Time advance** touches only the keys it changes. How often a
  watermark or a tick is written is decided at the gate, by `ingest`.
- **Evidence** is bounded by `omitted` (Section 9.1): an aggregate over
  ten thousand series does not make a ten-thousand-row answer.

### 15.2. Regular expressions

The language has no regular expression (Section 8). A backtracking
engine can be made to take time exponential in the input by a crafted
pattern (ReDoS), and the matcher runs in the write path. Even a
linear-time engine has a cost that depends on the pattern, which an
operator's declared bound would have to cover. If a later version adds a
pattern matcher, it MUST be one with a guaranteed linear bound and a
limit on the pattern's size, and it is a new operator version (Appendix
A.6).

### 15.3. Poison inputs

- A NaN never enters a stream. An infinity gives a sum no value while
  it is a term, and cannot leave the sum broken once it is gone, because
  sums are exact (Section 14.2).
- A value cannot make `ewma_band`'s state unusable (Section 9.8).
- A counter that goes down is a reset, by definition (Section 9.4); it
  is never an error, and it can never yield a negative increase.
- A label value is data wherever it appears: in a key, in evidence, in a
  diagnostic. The canonical form escapes every code point outside
  printable ASCII, so a name cannot smuggle a control character or a
  second key into the bytes that are hashed.
- A JSON object with one key twice is refused (GRG0100): two parsers
  could otherwise read two different definitions from the same bytes.
- A check whose evaluation raises is quarantined by a fact; it does not
  stop the shard's other checks or ingestion.

### 15.4. Shard isolation

No part of a definition can name another shard (Section 4.1). A
reference is to a check of the same config. Evaluation reads one
shard's log and writes one shard's decisions; an implementation MUST
NOT share operator state between shards.

### 15.5. A release as an attack on itself

A release that changes a decision without raising a semantics number
quarantines every check it touches, with no automatic re-arm (Section
11.4). The conformance corpus (Section 18) exists so that such a change
fails a test before it reaches a log.

## 16. Operational considerations

### 16.1. Backtest and replay

Because a check is a pure function of the log, a proposed config can be
evaluated over the recorded log and its decisions compared with the
recorded ones: "this change would have added 12 alerts and removed 3 in
the last 7 days". The backtest is the data-aware level of the compiler:
a process that reads the logs and writes nothing.

- A backtest starts each check from its initial state at the start of
  the range it reads, as a new check does at its definition (Section 6.7).
  So where the range begins in the middle of a check's history, its first
  decisions may differ from the recorded ones with no change of the
  config: an alert that was open there opens again, and a window begins
  empty.
- Time advance in a backtest comes from the watermarks and ticks in the
  log, never from the clock of the machine that runs it.

### 16.2. Explain

Every decision can be explained by the evidence of Section 9.1: the
root's claim, and under it each operator's claim down to the samples and
facts. An explanation is computed from the log and the definition; it
never asks the running `ingest`.

Two things an operator of gregoreo should expect:

- **A key that goes silent keeps its phase** (Section 4.6). A FIRING
  ratio whose traffic stopped stays FIRING. The evidence says `none`,
  and which side is missing.
- **A count debounce is a duration that depends on the events.** Three
  samples is 30 s at a 10 s scrape and 3 s at a 1 s one; over a stream
  driven by time advance it counts watermarks (GRG0602).

### 16.3. Changing a check

A changed definition is a new identity. It starts from its initial state
and judges what comes after its definition, with no announcement; the old
identity's alerts are closed. A check
that reads it changes identity too (Section 11.2), in the same config.

## 17. Operator registry

The registry is the list of what a definition may name. An entry is
added, or its version raised, only by a change of this document.

| Name | Kind | Version | Status | Reference | Notes |
|---|---|---|---|---|---|
| `phase-machine` | core | 1 | implemented | Section 10 | the version is `semantics`; today's check is `direction` `"above"` |
| `direction-below` | core | 1 | planned | Section 10.2 | the condition `v < threshold` |
| `canonical-form` | core | 1 | planned | Sections 7, 8, 11, 12, 13 | the tree, its validation and its identity |
| `select` | operator | 1 | planned | Section 9.2 | |
| `sum` | operator | 1 | planned | Section 9.3 | |
| `count` | operator | 1 | planned | Section 9.3 | |
| `min` | operator | 1 | planned | Section 9.3 | |
| `max` | operator | 1 | planned | Section 9.3 | |
| `avg` | operator | 1 | planned | Section 9.3 | |
| `increase` | operator | 1 | planned | Section 9.4 | |
| `rate` | operator | 1 | planned | Section 9.4 | |
| `ratio` | operator | 1 | planned | Section 9.5 | |
| `predict_linear` | operator | 1 | planned | Section 9.6 | |
| `time_to` | operator | 1 | planned | Section 9.7 | |
| `ewma_band` | operator | 1 | planned | Section 9.8 | |
| `count_over` | operator | 1 | planned | Section 9.9 | |
| `absent` | operator | 1 | planned | Section 9.10 | |
| `decision` | operator | 1 | planned | Section 9.12 | |
| `delivery` | operator | 1 | planned | Section 9.13 | |
| `all_firing` | operator | 1 | planned | Section 9.14 | |
| `any_firing` | operator | 1 | planned | Section 9.14 | |

The Status cell is exactly `planned` or `implemented`; anything to add
is in Notes. An entry is `implemented` when the Python reference has it
and passes every case that requires it (Section 18.2).

Rules for a new entry:

- It is specified under the headings of Section 9.1, with at least one
  marble case, and a step table if it is incremental.
- It declares a state bound in cells per key. An operator with no bound
  is not registered.
- It uses only the operations of Section 14.1, or this document is
  changed to define a new one exactly.
- **Its parameters are in the definition.** An operator whose behaviour
  depends on fitted numbers (a seasonal profile, the weights of a model)
  MUST take them as parameters of its node, or name by content hash a
  fact in the log that holds them. Either way they are hashed into the
  identity, and a replay reads the same numbers. An operator MUST NOT
  learn or fit anything during evaluation that is not a function of its
  declared state.

## 18. Conformance

### 18.1. The document is the test input

This document is the input to the tests of every implementation of the
language. The **conformance corpus** is extracted from this file,
`gregoreo/facts/docs/check-language.md`, by a program (the extractor); it is not a
second copy kept beside it.

The corpus tests three things. The evaluation of a config over events
is tested by the marble diagrams and the step tables. For definitions
there are **two conformance targets**, the two programs of Sections 7.5
and 7.6:

| Target | Its input | What a case compares | Its cases |
|---|---|---|---|
| the canonical validator (`ingest`) | bytes that claim to be canonical | accepted or refused; the diagnostics; the identity | `tree`, `refuse`, `warn` |
| the compiler | a source | the canonical bytes it produces, or the diagnostics | `compile`; and `tree`, `refuse` and `warn`, with their submission bytes as the source |

A conforming implementation:

1. passes every **required** case of the corpus (Section 18.2) for each
   target it implements;
2. meets the requirements that no case can state (Section 18.7);
3. agrees with the Python reference in a differential test on everything
   Section 14.4 lists.

The Python reference and the Rust port MUST both pass every required
case. A result is reported per case id: `pass`, `fail`, or `planned`.

### 18.2. Cases

A case is a block of this document preceded, on the line directly above
it, by a case comment:

```abnf
case-comment = "<!--" SP "case:" SP case-id *( ";" SP attribute ) SP "-->"
attribute    = requires / of / trace / node
requires     = "requires:" SP name *( "," SP name )
of           = "of:" SP case-id *( "," SP case-id )
trace        = "trace:" SP case-id
node         = "node:" SP [ check-name "#" ] pointer
case-id      = lc-alnum *( lc-alnum / "-" )
lc-alnum     = %x61-7A / DIGIT
name         = 1*( lc-alnum / "-" / "_" )      ; a registry name
check-name   = 1*( ALPHA / DIGIT / "_" )
pointer      = *( "/" 1*( ALPHA / DIGIT / "_" ) )
```

- `case-id` is unique in the file and stable: a case keeps its id for as
  long as it tests the same thing. An id is never reused.
- `requires` names the registry entries the case needs. A case is
  **required** when every entry it names has the status `implemented`,
  and **planned** otherwise. A step table takes the `requires` of the
  case it traces.
- `of` names the `tree` cases whose definitions are the config under
  test, in order. On a `compile` case it names the one `tree` case whose
  canonical bytes the compiler MUST produce.
- `trace` and `node` belong to step tables (Section 18.4).

The id is in a comment, not on the fence, for two reasons: the
repository's existing marble collector recognises only the bare fence,
and a Markdown table has no fence to carry it.

The kind of a case is what follows the comment:

| What follows | Kind | Section |
|---|---|---|
| a fenced block with the language `marble` | an executable marble | 18.3 |
| a fenced block with the language `marble-planned` | a planned marble | 18.3 |
| a table whose header row is `# / event / state before / state after / emits` | a step table | 18.4 |
| a fenced block with the language `tree` | a canonical tree | 18.5 |
| a fenced block with the language `refuse` | a refusal | 18.5 |
| a fenced block with the language `warn` | a warning | 18.5 |
| a fenced block with the language `compile` | a source for the compiler | 18.5 |

A fenced block opens with a line of three backticks and the language,
and closes with a line of three backticks, each indented at most three
spaces. A case comment followed by anything else is an error of the
document, and the extractor MUST fail on it rather than skip it.

The fence and the status say the same thing twice, on purpose: a marble
case that is required MUST use the fence `marble`, and one that is
planned MUST use `marble-planned`. The extractor fails when they
disagree. So when an operator's status becomes `implemented`, its
`marble-planned` blocks are renamed `marble` in the same change, and
from then on the repository's marble test runs them on every commit.

The corpus at this draft:

| Kind | Cases |
|---|---|
| executable marble diagrams | 11 |
| planned marble diagrams | 23 |
| step tables | 11 |
| canonical trees | 21 |
| refusals | 37 |
| warnings | 3 |
| compiler sources | 5 |
| all | 111 |

### 18.3. Marble diagrams

One column is one event of the log, in log order. Rows above are the
input; rows below are what is expected.

A block is UTF-8 text. Two characters outside ASCII occur in it, and no
others: `●` (U+25CF) and `○` (U+25CB).

```abnf
marble      = 1*( row LF )
row         = check-row / def-row / column-row
check-row   = "check:" 1*SP check-text
check-text  = "threshold" SP number *( "," SP setting )
setting     = ( "debounce" / "resolve_debounce" ) SP ( 1*DIGIT / duration )
            / "max_gap" SP duration
duration    = 1*DIGIT ( "ms" / "s" / "m" / "h" )
def-row     = "def" SP series-name ":" *( 1*SP pair )
pair        = label-name "=" label-value
label-name  = 1*( ALPHA / DIGIT / "_" )
label-value = 1*( %x21-2B / %x2D-5C / %x5E-7E )     ; VCHAR but "," and "]"
column-row  = row-name ":" 1*( 1*SP token )
row-name    = [ check-name "." ] kind [ "@" pointer ] [ "[" pair *( "," pair ) "]" ]
kind        = "t" / "series" / "value" / "out" / "count" / "phase" / "notify" / "at"
series-name = 1*( ALPHA / DIGIT )
token       = 1*( VCHAR / %x25CF / %x25CB )
number      = [ "-" ] 1*DIGIT [ "." 1*DIGIT ] [ "e" ( "+" / "-" ) 1*DIGIT ]
```

Each kind of row allows only the tokens its table below lists; `token`
is their common outer form.

**Layout.** Every column row has the same number of tokens. A column is
as wide as its widest token, columns are two spaces apart, and every row
starts at the same offset: the layout the repository's `render` draws.

**Input rows**

| Row | Token | Meaning |
|---|---|---|
| `check:` | text | executable blocks only: the check, in the words of a check file: `threshold <number>` then, optionally, `debounce`, `resolve_debounce` (an integer is a count, `30s` a duration) and `max_gap`, separated by commas |
| `def <name>:` | pairs | planned blocks only: the labels of the series called `<name>`, or of an alert's group |
| `t:` | a whole number | the event's time **in seconds**, on the event's own clock. The samples of one series are in increasing order of `t`; watermarks are, and ticks are. A sample MAY state a `t` below an earlier watermark's: a late sample |
| `series:` | see below | which event the column is |
| `value:` | a decimal number, `NaN`, `Infinity`, `-Infinity`, or `.` | the sample's value; `.` for an event that is not a sample |

Tokens of `series:`:

| Token | The event |
|---|---|
| `<name>` | a sample of the series `<name>` |
| `WM` | a watermark stating the column's `t` |
| `TICK` | a `WallClockTicked` stating the column's `t` |
| `drop(<name>)` | the series `<name>` is dropped |
| `sent(<name>)` | a `Delivered` fact holding the delivery, at the column's `t`, of the FIRING notification of the alert whose group is `<name>`, of the check the `delivery` node names |
| `closed(<name>)` | as `sent`, for the alert's OK notification |
| `ack(<name>)` | an acknowledgement of that alert at the column's `t` |

**Expected rows**

| Row | Token | Meaning |
|---|---|---|
| `out:` | a number, `Infinity`, `-Infinity`, `none`, or `.` | what the node emitted at this column: a value, `none`, or nothing |
| `count:` | a whole number or `.` | the count of the key's debounce window after the column, `.` for no window |
| `phase:` | `OK`, `PEND`, `FIRE`, `RESOLV` | the key's phase after the column; a key with no state is `OK` |
| `notify:` | `●`, `○`, `.` | the alert went FIRING, went OK, or nothing was notified |
| `at:` | a whole number or `.` | the time, in seconds on the check's clock, of the decisions made at this column (Section 5.6); `.` when none was made |

**Two steps in one column.** When a check has more than one step at an
event (Section 6.3) and a row has something to say in more than one of
them, the column's token is the steps' tokens joined by `>`, in order:
`1>0`, `●>○`. A step with nothing to say is left out of the join.
`count:` and `phase:` are always the state after the whole column.

A row name is qualified when the case needs it:

- `<check>.` in front, when `of` names several trees: the row is about
  that check. Without it, the row is about the only one.
- `@<pointer>` after `out`: the row is about that node of the tree.
  Without it, `out` is the root, the stream the condition reads.
- `[<pairs>]` at the end: the row is about that key (for `notify`, that
  group). Without it the case has one key per check, and the row is
  about that key in every column, the columns of a watermark, a tick or
  another check's event included.

An expected row that is absent is not compared. A row that is present
MUST be right in every column.

**Numbers.** A number token denotes the float nearest to the decimal
written. A case compares floats as 64 bits (Section 14.4). The cases of
this document are built so that every expected number is either exact in
a float, or the single correctly rounded result of one division whose
operands are stated.

**The fixed context of an executable block.** A `marble` block has no
`def` rows, and its check is not a tree. The runner supplies, the same
for every block: a check named `marble` of type `threshold` with
`direction` `"above"`, over the series whose labels are `__name__` = `m`
and `series` = the column's `series:` token (`-` when the row is
absent). Nothing else is defaulted: the cases of this document always
write `t:`.

**A known gap of today's runner.** The repository's marble runner
refuses any `t:` row that goes back anywhere along the row. That is
stricter than the table above, which orders `t` per series, per
watermarks and per ticks, and lets a late sample, or a second series
behind the first, go back. Every `marble` block of this document has one
rising time axis, so all of them run today. A block such as
`decision-late-sample` cannot become executable until the runner takes
the rule of this section; that change belongs with the extractor
(Section 18.6).

**Running a planned block.** The config is the definitions `of` names.
The events are fed in column order through the shard's whole evaluation
(Section 6). After each column the expected rows are compared.

### 18.4. Step tables

A step table shows one node's state through the events of a marble case.
Its comment names that case with `trace`, and the node with `node` (a
pointer into the tree, with `<check>#` in front when the case has
several).

The table's header row is exactly:

    | # | event | state before | state after | emits |

| Column | Content |
|---|---|
| `#` | the column number of the traced marble, from 1; every column of it has one row, in order |
| `event` | prose for the reader; not compared |
| `state before`, `state after` | the node's state before and after the column, for the node's one key in the traced case (a step table traces a case with one key at that node): `-` for no state, or fields separated by `, ` |
| `emits` | a token of an `out` row |

```abnf
state      = "-" / field *( "," SP field )
field      = field-name [ "[" series-name "]" ] "=" value [ "@" seconds ] [ SP "stale" ]
           / field-name "=[" [ item *( SP item ) ] "]"
item       = value [ "@" seconds ]
value      = number / "none"
field-name = 1*( ALPHA / "_" )
seconds    = 1*DIGIT
```

`number` is that of Section 18.3.

The field names are those of each operator's State table (Section 9). A
time after `@` is in seconds, as in the traced marble. `sum` is written
as the exact sum.

A step table passes when, at each column of the traced case, the node's
state before and after the event and its emitted token are as written.
The state compared is the abstract state a snapshot holds, not a layout
in memory.

### 18.5. Trees, refusals and sources

A `tree`, a `refuse`, a `warn` and a `compile` block each hold one JSON
object, pretty-printed.

```abnf
tree-block    = object   ; members "definition", "identity"
refuse-block  = object   ; members ( "definition" / "definitions" / "bytes" ), "code", "pointer"
warn-block    = object   ; members "definition", "code", "pointer"
compile-block = object   ; members "source", and both "code" and "pointer" or neither
```

`object` is the JSON object of RFC 8259. The comment of a `compile`
block carries `of`, with exactly one case id, when the block has no
`code`, and no `of` when it has one.

**Submission bytes.** A `definition` in a block is a JSON value on a
page; what is submitted is bytes. They are made from the value by rules
1 to 4 and 6 of Section 7.4 (sorted keys, no whitespace, the string
escapes, integers, `null`), with two differences that keep a wrong input
wrong:

- every list is written in the order the block gives, never sorted;
- every number token is copied as the block writes it: `13` stays `13`,
  `4.0` stays `4.0`, `-0.0` stays `-0.0`.

For a valid definition these are its canonical bytes. `definitions` is a
config (Section 7.5): the submission bytes of each definition, in the
list's order, submitted together. An element of `definitions` that is a
JSON string is the exact bytes of that definition, as `bytes` is.
`bytes` is submitted as it is.

A **tree** case:

| Member | Meaning |
|---|---|
| `definition` | a definition, as a JSON value |
| `identity` | the expected `name@version` |

It passes when the definition is accepted with no diagnostic of severity
`error` or `warning`, and the identity computed from its canonical bytes
(Sections 7.4, 11.1) is the one written. A tree that refers to another check
(`check_version`) is validated together with the trees it refers to.

A **refusal** case:

| Member | Meaning |
|---|---|
| `definition` | one definition, as a JSON value; or |
| `definitions` | a config of several, as a list, each a JSON value or a JSON string of its exact bytes; or |
| `bytes` | the exact bytes submitted, as a JSON string |
| `code` | the diagnostic code that MUST be reported |
| `pointer` | where, as a JSON Pointer |

It passes when the input is refused, the diagnostics of severity `error`
are exactly the one written (that code at that pointer, Section 13.4),
and nothing was written: a refusal changes no state.

A **warning** case has a `definition`, a `code` and a `pointer`. It
passes when the definition is accepted, with no diagnostic of severity
`error`, and its diagnostics of severity `warning` are exactly the one
written.

A **compile** case is a source for the compiler (Section 7.6):

| Member | Meaning |
|---|---|
| `source` | the exact text given to the compiler, as a JSON string |
| `code`, `pointer` | when present: the one diagnostic that MUST be reported |

Without `code`, it passes when the source is accepted with no
diagnostic of severity `error`, and the bytes produced are, byte for
byte, the canonical bytes of the tree case `of` names. With `code`, it
passes when the source is refused, the diagnostics of severity `error`
are exactly the one written, and no bytes are produced.

**Which target runs which case.** The canonical validator is run on
every tree, refusal and warning case, with the submission bytes. The
compiler is run on every compile case, and on every tree, refusal and
warning case with the submission bytes as its source. There its result
MUST be the one the case states, with one exception that Section 7.6
makes: a refusal whose code is GRG0107 is a source the compiler MUST
accept, and from it produce bytes the canonical validator accepts. The
canonical validator is not run on a `source`.

### 18.6. The extractor

The extractor is a test helper; no code of the product depends on it.
From the text of this file it yields, for each case comment: the id, the
kind, the attributes, the status (from the registry table of Section 17,
which it reads from this file too) and the block's text and first line
number.

It MUST fail, naming the line, on: an id used twice; a case comment not
directly followed by a block of a known kind; an `of` or `trace` that
names no case of the right kind; a `compile` case with both an `of` and
a `code`, or with neither; a `requires` that names no registry entry; a
marble fence that disagrees with the case's status; a block that does
not parse by the grammars above.

It also MUST fail when it finds no case at all, so that a renamed file
or a changed fence cannot make the corpus quietly empty.

The `marble` blocks of this file are collected today by the
repository's marble test, which runs every `marble` block under
`docs/`. The `marble` blocks of `gregoreo/facts/docs/checks.md` are run by the same
test and are cases of `phase-machine` too; they predate case ids, and
are named by file and line until they are given ids.

### 18.7. What the cases do not state

A conforming implementation also passes its own tests of these, which a
page cannot hold:

- **Limits**: for each limit of Section 12.1, an input at the limit is
  accepted and one just over it is refused with the code listed.
- **Bytes**: inputs that are not UTF-8 (a text in UTF-16 or UTF-32, a
  broken sequence), start with a byte order mark, are not JSON, hold a
  key twice, hold a lone
  surrogate (escaped as `\ud800` or as raw bytes), or hold a number token
  that is too long, not finite (`NaN`, `Infinity`, `1e999`) or zero with
  a digit that is not (`1e-999`), are refused (GRG0100); bytes nested 32
  levels deep are read and 33 are refused (GRG0505), JSON or not, and
  with an opening bracket inside a string not counted;
  every decoder of a definition is fuzzed, with hostile inputs mixed
  into the random ones.
- **Batches**: the same events split into batches at every position
  give the same decisions and the same state (Section 6.5).
- **Replay**: a restart from a snapshot, a full replay and the live run
  decide the same (Section 11.4).
- **Refusals change nothing**: after a refused definition, the log and
  every state are byte for byte as before.
- **Agreement**: over a shared corpus of sources, generated and
  hostile, the compiler and the canonical validator agree as Section 7.6
  requires: every output of the compiler is accepted by the validator,
  and the compiler's diagnostics for an input are the validator's
  stages run without the canonical-bytes stage and with GRG0504
  measured on the output. The Python reference and the Rust port
  agree on Section 14.4.
- **The front end**: what a config file or a template leaves out or
  spells in its own way (Section 21) is tested by the compiler's own
  tests. No case of this corpus starts before the source form.

### 18.8. Rules for writing a case

1. **Expected values are derived by hand in this document.** They are
   never copied from the output of gregoreo. An identity hash is the
   exception that proves the rule: it is computed from the canonical
   bytes with a SHA-256 tool that is not gregoreo.
2. **A case states its inputs completely.** Every parameter of a tree is
   written; a marble writes `t:` for every column; there is no default a
   reader must know.
3. **A floating-point expectation is exact.** It is a number exact in a
   float, or the rounding rule is stated beside it. "About 0.33" is not
   an expectation.
4. **A case tests one thing**, and its id says which.
5. **A diagram never says more than the text.** A case that shows a
   behaviour the normative text does not state is a defect of the text.

## 19. Examples

Each example is a complete check: its tree as a picture, its canonical
definition, and a marble case with hand-derived values.

### 19.1. A disk that will be full in 4 hours

The free bytes of each filesystem, fitted with a line over the last 6
hours. The question can be asked two ways, and both are checks.

```mermaid
flowchart TD
  S["select node_filesystem_avail_bytes<br/>key: series"] --> P["predict_linear<br/>window 6 h, horizon 4 h"]
  P --> C1["below 0"]
  C1 --> M1["series phase machine<br/>one alert per instance, mountpoint"]
  S2["select node_filesystem_avail_bytes<br/>key: series"] --> T["time_to<br/>window 6 h, target 0"]
  T --> C2["below 4 h"]
  C2 --> M2["series phase machine<br/>one alert per instance, mountpoint"]
```

**How much will be left in 4 hours?** `predict_linear`, below zero:

<!-- case: tree-disk-full-in-4h; requires: canonical-form, direction-below, select, predict_linear -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "disk_full_in_4h",
    "input": {
      "op": "predict_linear",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "node_filesystem_avail_bytes"
        }
      },
      "window": {
        "ms": 21600000,
        "max_samples": 1440
      },
      "horizon": 14400000
    },
    "direction": "below",
    "threshold": 0.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null,
    "independent_by": [
      "instance",
      "mountpoint"
    ]
  },
  "identity": "disk_full_in_4h@2232c4271955f020"
}
```

**When will it be full?** `time_to` zero, below 4 hours (14400000 ms):

<!-- case: tree-disk-full-within-4h; requires: canonical-form, direction-below, select, time_to -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "disk_full_within_4h",
    "input": {
      "op": "time_to",
      "version": 1,
      "input": {
        "op": "select",
        "version": 1,
        "matcher": {
          "__name__": "node_filesystem_avail_bytes"
        }
      },
      "window": {
        "ms": 21600000,
        "max_samples": 1440
      },
      "target": 0.0
    },
    "direction": "below",
    "threshold": 14400000.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null,
    "independent_by": [
      "instance",
      "mountpoint"
    ]
  },
  "identity": "disk_full_within_4h@50b66bcc1a4b7d2a"
}
```

The window of 6 hours holds 1440 samples at a 15 s scrape; each check's
state bound is `2 * 1440 + 4 = 2884` cells per filesystem.

The case uses one sample an hour, to fit a page. The disk loses
3686400000 bytes an hour, which is exactly 1024 bytes per millisecond,
from 22118400000 free: it is full 6 hours after the first sample.

<!-- case: disk-predict-linear; requires: canonical-form, direction-below, select, predict_linear; of: tree-disk-full-in-4h -->
```marble-planned
def d:   __name__=node_filesystem_avail_bytes instance=db1 mountpoint=/data
t:       0            3600         7200         10800
series:  d            d            d            d
value:   22118400000  18432000000  14745600000  11059200000
out:     none         3686400000   0            -3686400000
phase:   OK           OK           OK           FIRE
notify:  .            .            .            ●
```

<!-- case: disk-time-to; requires: canonical-form, direction-below, select, time_to; of: tree-disk-full-within-4h -->
```marble-planned
def d:   __name__=node_filesystem_avail_bytes instance=db1 mountpoint=/data
t:       0            3600         7200         10800
series:  d            d            d            d
value:   22118400000  18432000000  14745600000  11059200000
out:     none         18000000     14400000     10800000
phase:   OK           OK           OK           FIRE
notify:  .            .            .            ●
```

The derivation of the last column, in the fit of Section 9.6, with `x`
in milliseconds from the first sample:

| Quantity | Value |
|---|---|
| `x` | 0, 3600000, 7200000, 10800000 |
| `N`, `Sx`, `Sy` | 4, 21600000, 66355200000 |
| `Sxx` | 181440000000000 |
| `Sxy` | 291962880000000000 |
| `D = N * Sxx - Sx * Sx` | 725760000000000 - 466560000000000 = 259200000000000 |
| `N * Sxy - Sx * Sy` | 1167851520000000000 - 1433272320000000000 = -265420800000000000 |
| `b` | -1024 |
| `a = (Sy - b * Sx) / N` | (66355200000 + 22118400000) / 4 = 22118400000 |
| predicted at `x = 10800000 + 14400000` | 22118400000 - 1024 * 25200000 = -3686400000 |
| `now = a + b * 10800000` | 11059200000 |
| `time_to = (0 - now) / b` | 10800000 |

Every number in the table is exact in a float: each is a whole number
whose odd part is below `2^53`. At the third column the two checks sit
exactly on their thresholds (`0` is not below `0`; 14400000 is not below
14400000), and neither fires.

The fitted line and its meeting with zero (informative):

```text
free bytes (x 3686400000)
  6 | x
  5 |    x
  4 |       x
  3 |          x              <- now, t = 3 h: the line is at 3
  2 |             .
  1 |                .
  0 +--+--+--+--+--+--o--+--  <- the line meets 0 at t = 6 h: time_to = 3 h
 -1 |                    .    <- t = 7 h, 4 h ahead: predict_linear = -1
    0  1  2  3  4  5  6  7    t (hours)
       x = sample   . = fitted line ahead   o = target reached
```

### 19.2. An SLO: the error ratio of each service

The share of requests that failed in the last 5 minutes, per service.
The errors are the requests with a 5xx code; one series can feed both
sides of the ratio.

```mermaid
flowchart TD
  E["select http_requests_total<br/>code in 500, 502, 503"] --> EI["increase, window 5 min<br/>key: series"]
  R["select http_requests_total"] --> RI["increase, window 5 min<br/>key: series"]
  EI --> ES["sum by service<br/>stale after 2 min"]
  RI --> RS["sum by service<br/>stale after 2 min"]
  ES -- numerator --> Q["ratio on service"]
  RS -- denominator --> Q
  Q --> C["above 0.01"]
  C --> M["series phase machine<br/>one alert per service"]
```

`increase` is taken per series and then summed, never the other way: a
reset of one counter is invisible in a sum (GRG0601).

<!-- case: tree-slo-error-ratio; requires: canonical-form, select, increase, sum, ratio -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "slo_error_ratio",
    "input": {
      "op": "ratio",
      "version": 1,
      "numerator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "increase",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "http_requests_total",
              "code": {
                "in": [
                  "500",
                  "502",
                  "503"
                ]
              }
            }
          },
          "window": {
            "ms": 300000,
            "max_samples": 32
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 120000
      },
      "denominator": {
        "op": "sum",
        "version": 1,
        "input": {
          "op": "increase",
          "version": 1,
          "input": {
            "op": "select",
            "version": 1,
            "matcher": {
              "__name__": "http_requests_total"
            }
          },
          "window": {
            "ms": 300000,
            "max_samples": 32
          }
        },
        "by": [
          "service"
        ],
        "stale_after": 120000
      },
      "on": [
        "service"
      ]
    },
    "direction": "above",
    "threshold": 0.01,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null,
    "independent_by": [
      "service"
    ]
  },
  "identity": "slo_error_ratio@e811768fcbc1762d"
}
```

Its state bound is `2 * (2 * 32 + 2 + 37) + 5 + 4 = 215` cells per key.

Two series of one service: `ok` (code 200) and `err` (code 500). `err`
matches both matchers, so its growth counts in the numerator and in the
denominator, and the ratio is evaluated once for its sample.

<!-- case: slo-error-ratio; requires: canonical-form, select, increase, sum, ratio; of: tree-slo-error-ratio -->
```marble-planned
def ok:                  __name__=http_requests_total service=api code=200
def err:                 __name__=http_requests_total service=api code=500
t:                       0     0    60    60   120   120   180
series:                  ok    err  ok    err  ok    err   ok
value:                   1000  10   1100  10   1196  14    1796
out@/input/numerator:    .     .    .     0    .     4     .
out@/input/denominator:  .     .    100   100  196   200   800
out:                     .     .    none  0    0     0.02  0.005
phase:                   OK    OK   OK    OK   OK    FIRE  OK
notify:                  .     .    .     .    .     ●     ○
```

- Columns 1 and 2: one point per series, so each `increase` is `none`;
  a `sum` that has no contribution yet emits nothing.
- Column 3: `ok` grew by 100. The denominator is 100, the numerator has
  no value: the ratio is `none`, not 0.
- Column 4: `err` grew by 0. Numerator 0, denominator `100 + 0`.
- Column 6: `err` grew by 4. Numerator 4, denominator `196 + 4 = 200`;
  `fl(4 / 200)` is the float nearest 0.02, above 0.01.
- Column 7: `ok` grew by 796 over the window. Denominator `796 + 4 =
  800`; `fl(4 / 800)` is the float nearest 0.005.

### 19.3. An anomaly: latency outside its usual band

The check of Section 9.8, `tree-latency-anomaly`: a value more than 2
deviations above the exponentially weighted mean.

```mermaid
flowchart TD
  S["select latency_ms<br/>key: series"] --> E["ewma_band<br/>alpha 0.5, from the 3rd value"]
  E --> C["above 2"]
  C --> M["series phase machine"]
```

Its first case is `ewma-band-update` (Section 9.8). This one shows that
a value that is not finite neither gets a z-score nor moves the band:
the 14 that follows is judged against the same mean and deviation as in
that case.

<!-- case: ewma-ignores-non-finite; requires: canonical-form, select, ewma_band; of: tree-latency-anomaly -->
```marble-planned
def a:   __name__=latency_ms service=api
t:       0     15    30        45
series:  a     a     a         a
value:   10    12    Infinity  14
out:     none  none  none      3
phase:   OK    OK    OK        FIRE
notify:  .     .     .         ●
```

### 19.4. Escalation: not acknowledged in 15 minutes

`cpu_hot` (Section 9.12) fires and its notification is delivered. If
nobody acknowledges it for more than 15 minutes of wall time, a second
check fires; its notification is the escalation. Nothing here is a
timer: the 15 minutes are measured between a delivery fact and the
`WallClockTicked` facts that `deliver` reports.

```mermaid
flowchart TD
  S["select cpu_usage"] --> H["cpu_hot<br/>above 0.9"]
  H -- "notification" --> D(["deliver"])
  D -- "Delivered, ticks, acknowledgement<br/>(facts, through ingest)" --> U["delivery of cpu_hot<br/>clock: wall"]
  U --> C["above 900000 ms"]
  C --> M["cpu_hot_unacked<br/>series phase machine"]
```

<!-- case: tree-cpu-hot-unacked; requires: canonical-form, select, delivery -->
```tree
{
  "definition": {
    "type": "threshold",
    "semantics": 1,
    "name": "cpu_hot_unacked",
    "input": {
      "op": "delivery",
      "version": 1,
      "check": "cpu_hot",
      "check_version": "d988008189fba5c4"
    },
    "direction": "above",
    "threshold": 900000.0,
    "debounce": null,
    "resolve_debounce": null,
    "max_gap": null
  },
  "identity": "cpu_hot_unacked@9fb353f2e1723a4f"
}
```

`cpu_hot` has no `independent_by`, so it has one alert, whose group has
no labels (`def g:`). The sample's time is data time; every other
column's is wall time.

<!-- case: escalation-not-acknowledged; requires: canonical-form, select, delivery; of: tree-cpu-hot, tree-cpu-hot-unacked -->
```marble-planned
def a:                   __name__=cpu_usage host=a
def g:
t:                       0     100      400     1000    1010    1020
series:                  a     sent(g)  TICK    TICK    TICK    ack(g)
value:                   0.95  .        .       .       .       .
cpu_hot.notify:          ●     .        .       .       .       .
cpu_hot_unacked.out:     .     0        300000  900000  910000  0
cpu_hot_unacked.phase:   OK    OK       OK      OK      FIRE    OK
cpu_hot_unacked.notify:  .     .        .       .       ●       ○
```

- Column 2: the notification was delivered at wall time 100 s. Nothing
  has waited yet.
- Column 4: the tick at 1000 s is exactly 900 s later. 900000 is not
  above 900000.
- Column 5: 910 s: the escalation fires.
- Column 6: the acknowledgement ends the wait; the value is 0 and the
  escalation resolves.

## 20. Models beyond the registry (informative)

Seasonal and learned models are natural operators for this language, and
none is registered in this version. This section sketches how they would
fit; the binding rule for them is in Section 17.

- **Holt-Winters** (triple exponential smoothing) keeps a level, a trend
  and one seasonal term per slot of the season. Its state is `2 + m`
  cells per key for a season of `m` slots, so it fits the cost model.
  Two things need a decision before it can be registered: the season is
  defined in data time, so the mapping of a timestamp to a slot must be
  integer arithmetic on the timestamp; and its initial seasonal terms
  must come from somewhere, which leads to the next point.
- **Fitted parameters.** A model with numbers learned from history (a
  seasonal profile, regression weights, the thresholds of an isolation
  forest) is deterministic on replay only if those numbers are part of
  the check. They are therefore parameters of the node, or a fact in the
  log named in the node by its content hash. Refitting a model produces
  a new definition and so a new identity: "the model changed" is visible
  in the log like any other change of a check, and a backtest can
  compare the two.
- **No training in the write path.** Fitting is a job for a process that
  reads the logs, like the backtest. Evaluation only applies a model.
- **Arithmetic.** A model that needs `exp` or `log` needs this document
  to define them exactly first (Section 14.1), for example by a stated
  algorithm built from the operations already allowed.

## 21. The template layer (informative)

The canonical form is exact and verbose. People write something
shorter, and the config compiler turns it into the canonical form. This
section sketches that layer, the compiler's front end: it ends at the
source form, where Section 7.6 begins. Nothing in it is part of the
standard, and nothing it produces is trusted by `ingest` (Section 7.5).

- **Config files** use readable spellings that have one meaning each: a
  duration as `"5m"`, a debounce as `3` or `"30s"`, a reference by check
  name alone, operator versions left out, `all_firing(a, b)` for a
  check over that node. The compiler writes the list of an `all_firing`
  in order and its condition (`above 0.5`), the
  integers, the current versions and each `check_version`.
- **A template** is a definition with typed parameters: a label name, a
  label value, a number, a duration, a count, or one of a listed set of
  words. An instance supplies the values, and each instance compiles to
  one definition with its own name.
- **Interpolation is restricted.** A parameter stands for one whole JSON
  value, or for a part of a check's name. It cannot produce a key, an
  operator or a piece of structure. There are no loops, no conditions
  and no expressions: a template is not a program, so its expansion
  always ends and its size is known before it starts.
- **Diagnostics point at what the author wrote**: the template file and
  the instance, with the JSON Pointer of Section 13.2 into the expanded
  definition.

A later text syntax would sit at the same place: one more front end
that compiles to the tree.

## Appendix A: Open issues

Each item was chosen while writing and is written into the body as
normative, so the document reads as one language. They are ordered by how
much of the language changes if the answer is different.

- **A.1 to A.5 are decided** (2026-12-16), as recommended. They stay
  here as the record of the options; the sections they name are settled.
- **A.6 onward await confirmation.**

### A.1. Every check gets a tree: `input` replaces `matcher`

**Decided: (b), 2026-12-16.**

- **Now.** A definition holds `matcher` at the top; there is no tree.
- **Options.** (a) Keep `matcher` for plain checks and add `input` only
  for checks with operators: no existing identity changes, but there are
  two canonical forms for "a threshold over selected series". (b) Every
  definition holds `input`; a plain check's is a `select` node. A config
  file may still write `matcher` as sugar.
- **Recommendation.** (b): one form, one validator, one thing hashed.
- **What it changes.** Sections 7.1 and 9.2. With (b), every existing
  check's identity changes once, as when the debounce changed form. The
  key `direction` is part of the tree's form and is decided with it:
  every definition writes it. Which comparisons it offers, and whether
  they are strict, is A.7.

### A.2. Sums are exact, not running floats

**Decided: (b), 2026-12-16.**

- **Options.** (a) The value of a sum is the recurrence "subtract the
  old, add the new" in floats: simplest code, but the value depends on
  history, a large contribution destroys the small ones for good, and a
  backtest decides differently from the live run. (b) The
  value is the exact sum rounded once, kept by an exact accumulator. (c)
  Recompute from all contributions at every arrival: exact enough, but
  O(n) per sample.
- **Recommendation.** (b).
- **What it changes.** Sections 9.3, 9.4, 9.6 and 14.2; the state bound
  of `sum` and `avg` (35 cells of accumulator and counter against 1);
  every expected value whose terms are not exactly representable. A
  term that is not finite gives no value rather than an infinite sum,
  so that no order of terms can matter.

### A.3. Semantics numbers per operator, and references by version

**Decided: (b) and (b), 2026-12-16.**

- **Options for the number.** (a) One `semantics` number for the whole
  language: a change to one operator changes every check's identity. (b)
  One at the top for the model and the series phase machine, and a `version` in
  each node.
- **Options for a reference.** (a) By name only: changing a check leaves
  the identities of the checks that read it unchanged, although what
  they decide changed. (b) By name and version, written by the compiler.
- **Recommendation.** (b) and (b): an identity changes exactly when what
  the check decides can change.
- **What it changes.** Sections 7.2, 9.11 and 11; every canonical tree
  and identity in this document.

### A.4. Joins are one to one, through a named aggregation

**Decided: (b), 2026-12-16.**

- **The proposal.** A multi-input operator's sides are each aggregated
  to the `on` key first, so every join is 1:1; there is no `group_left`
  or `group_right`.
- **Options.** (a) The join aggregates each side itself, with a function
  it implies (`sum`). (b) The canonical form requires each side to
  arrive already keyed by `on`, which only an aggregation in the
  definition can do; a front end may insert it.
- **Recommendation.** (b): the function and its `stale_after` are stated
  where the reader looks, and `ratio` keeps no contributions of its own.
- **What it changes.** Section 9.5 and GRG0302. With (a), `ratio` gains
  `stale_after` and the state of two aggregations.

### A.5. A missing side is no value; silence never moves a phase

**Decided: (a), as written, 2026-12-16.** `none` never moves a phase.

- **The proposal.** A missing side of a join gives `none`: not 0, and
  not an alert. `none` does nothing at the series phase machine. `absent` is
  its own operator.
- **Options.** (a) As proposed. (b) `none` resolves a firing key after
  `resolve_debounce`. (c) A parameter per check.
- **Recommendation.** (a): it is the rule a NaN already follows, and it
  keeps one meaning for "no data".
- **What it changes.** Sections 4.6, 9.5, 9.10 and 10.4. The cost of
  (a): a FIRING key whose data stops stays FIRING until its series is
  dropped, unless the author adds `absent`.

### A.6. Matchers: equality and a set

- **The proposal.** A matcher is equality or `in`. No regular
  expression, because a cost bound must be declared; no negation.
- **Options.** (a) As proposed. (b) Add a linear-time pattern engine
  (RE2-style) later, with a limit on the pattern. (c) Add `not` and
  `not_in`, which are as cheap as their positive forms.
- **Recommendation.** (a) now; (c) is small if a real check needs it;
  (b) only with a measured need.
- **What it changes.** Sections 8 and 15.2.

### A.7. `direction`, and strict comparison

- **The proposal.** `direction` is `"above"` or `"below"`, both strict.
- **Options.** (a) As proposed. (b) Four comparisons (`>`, `>=`, `<`,
  `<=`). (c) No direction: "below" is written by negating the value with
  an operator.
- **Recommendation.** (a). Whether `direction` has a default (`"above"`,
  to keep today's files unchanged) is a question for the config layer;
  the canonical form always writes it (decided with A.1).
- **What it changes.** Section 10.2, the values `direction` may take,
  and `count_over`'s parameter of the same name.

### A.8. A duration window is bounded by `max_samples`

- **Why.** A window of 5 minutes holds as many points as the sender
  sends; the state bound must be known at load.
- **Options.** (a) `max_samples` is required; a fuller window drops its
  oldest point and says `truncated` in the evidence. (b) A fuller window
  gives `none`. (c) No bound per window, and a budget enforced at run
  time by quarantine.
- **Recommendation.** (a), with the data-aware warning GRG0702.
- **What it changes.** Sections 5.5 and 12.2 and every duration window.

### A.9. The watermark

- **Open.** Who writes a watermark and when; the allowed lateness; and
  whether samples may arrive out of order per series. All belong to the
  watermark's own decision record.
- **What this document assumes.** Only that a watermark is a fact in
  the shard's log that raises data time. How often it is written sets
  the delay of `absent` and of staleness.
- **What it changes.** Section 5.3, and the cadence in every case with a
  `WM` column. If late samples are admitted, Section 5.5 must say what a
  window does with a point older than its newest.
- **What already depends on it.** This document assumes a sample may
  carry a time below the watermark: the sentence of Section 5.4 that
  says so, and the case `decision-late-sample` (Section 9.12), whose
  third column is such a sample. If the watermark's decision refuses
  late samples at the gate, that sentence and that case go; the stamp of
  `decision` stays, since two series of one group can still be skewed.

### A.10. Decisions not caused by a sample

- **Now.** A decision's cause is `sample`, `series_dropped` or
  `removed`, and only a sample's decisions are recorded with their
  event. The format has `check_defined` too, which no decision has any more.
- **The proposal.** Four more causes (`watermark`, `tick`, `decision`,
  `delivery`), each recorded in the same unit as its causing event.
- **The time of a decision** is not open (Sections 5.4 and 5.6), nor is
  the time of any update a wall-clock fact causes: a decision caused
  by a wall-clock fact (a drop, a definition) carries time on its check's
  clock, never the fact's `at`. Today a drop's closing is stamped with
  the wall-clock `at`; that changes with the language. One detail of the
  rule is this draft's: where a shard has no watermark yet, its data
  time is undefined, so the rule takes the greater of the key's previous
  update and shard time, which is always defined for a key that has a
  phase.
- **What it changes.** Sections 5.6 and 10.7, the transition table's
  key, and the formats that record a decision.

### A.11. Event inputs

- **Open.** The schema of the acknowledgement fact; whether `delivery`
  should yield the age of the unacknowledged notification (as written)
  or raw delivery events for further operators; operators over problems
  and the facts of a check; and when a key of an event input ends.
- **Recommendation.** Keep `decision` and `delivery` as written until a
  second use needs more; decide the acknowledgement fact with the
  `deliver` process.
- **What it changes.** Sections 4.4, 6.6, 9.11 to 9.14 and 19.4.

### A.12. Evidence

- **Open.** Whether an operator's evidence is recomputed by replay when
  asked for, or recorded with the decision; and the cap on rows.
- **Recommendation.** Recomputed: evidence is a pure function of state
  and event, and recording it would put a large, unbounded payload in
  the write path.
- **What it changes.** Section 9.1.

### A.13. The numbers

- **Open.** Every limit marked "proposed" in Section 12.1 (the nesting
  of the bytes, 32 levels, is one: any number from 12 to 64 keeps valid
  definitions in and stays under the parsers' own limits), and a limit
  on a shard's series, without which a state bound per key says nothing
  about total memory.
- **What it changes.** Section 12.1 only; no semantics.

### A.14. `ewma_band` smooths per sample only

- **Why.** A time-based smoothing needs `exp`.
- **Options.** (a) Count form only. (b) Define `exp` exactly in this
  document. Also open: whether a deviation of zero should give `none`
  rather than an infinite z-score.
- **Recommendation.** (a) until a check needs (b).
- **What it changes.** Sections 9.8 and 14.1.

### A.15. `min` and `max` are not O(1)

- **Why.** When the extreme contribution changes, the next one must be
  found. The decision "O(1) per sample" holds for `sum`, `count` and
  `avg`.
- **Options.** (a) Accept O(log n) for `min` and `max`. (b) Leave them
  out of this version.
- **Recommendation.** (a).
- **What it changes.** Sections 9.3 and 12.2.

### A.16. Case ids sit in a comment

- **Why.** The existing marble collector matches only the bare fence,
  and a table has no fence.
- **Options.** (a) A comment line above every case. (b) An attribute on
  the fence, with the collector changed, and step tables as fenced
  blocks.
- **Recommendation.** (a).
- **What it changes.** Section 18.2 only.

### A.17. Smaller choices made by this draft

- Negative zero is refused as a parameter (GRG0201, Section 7.4), and
  is told by the token's spelling, with one code wherever a number may
  stand (Section 7.3).
- A number token that has a digit other than `0` and whose nearest
  float is zero (`1e-999`) is refused as not finite ones are (GRG0100).
  Without it `-1e-999` would be a negative zero that its spelling does
  not show.
- The time of an `AlertChanged` is that of the key's decision that
  caused it, so it may go back between two changes of one alert; the
  `decision` node's stamp keeps its stream in order (Sections 5.6,
  9.12). The other choice, a time kept per alert that never goes back,
  costs a cell of state per alert outside any tree.
- A reference to a name defined twice gets no diagnostic beyond the
  GRG0404 (Section 13.4).
- In the kinds stage, a `decision` or `delivery` node that names a
  definition with a diagnostic of that stage is not checked, and nothing
  above it is (Section 13.4).
- In the structure stage, a node is told by its position (the value of
  `input`, `numerator` or `denominator`), before any shape is known.
- The order of the three checks on bytes: size, nesting, then encoding
  and JSON, so bytes in UTF-16 nested too deep by the byte count are
  GRG0505 (Section 13.4).
- The closed lists of what triggers each warning (Section 13.6).
- Several steps of one check at one event are written in a marble as
  tokens joined by `>` (Section 18.3).
- A float parameter written as an integer token is refused by its bytes
  (GRG0107), not by its type (Section 7.3).
- `rate` is per second; `time_to` and `delivery` are in milliseconds.
- A point exactly as old as a duration window stays in it; a
  contribution exactly `stale_after` old stays; a key exactly `after`
  silent is not absent.
- `time_to` gives "never" for a line that has already passed its target
  (Section 9.7).
- The linear fit centres time but not the value. Centring the value too
  would lose less precision for a large, nearly flat series.
- `absent` knows only keys that have reported.
- The numbering of the diagnostic codes.
- `count_over` reports from the first point, before its window is full.

### A.18. What the compiler's cases start from

- **Decided** (2026-12-16). There are two conformance targets for
  definitions, the canonical validator and the compiler, and the
  compiler has cases of its own kind (`compile`).
- **Open.** What a source is. This draft: the source form, a JSON text
  with nothing left out, so the compiler under test changes spelling
  only (Section 7.6), and its front end (config files, templates) is
  tested outside this corpus.
- **Options.** (a) The source form, as written. (b) The config file
  language itself is specified here, and compile cases start from a
  config file; Section 21 becomes normative. (c) A middle form: the
  source form, where durations may be strings and versions may be left
  out.
- **Recommendation.** (a) now. (b) when the config file language is
  designed, as cases added beside these.
- **A source spelling lowers one to one.** A front end's
  `all_firing(a, b)` and `any_firing(a, b)` each become exactly one node
  of Section 9.14, with the references in order and the condition
  `above 0.5`; nothing is expanded into several checks. Under option (b)
  that lowering is specified here.
- **Also this draft's.** The size limit (GRG0504) is measured on the
  compiler's output, not on the source, so a source with much whitespace
  is not refused for it. A limit on the size of a source is then the
  compiler's own.
- **Decided** (2026-12-16): the one stage the compiler leaves out is
  the canonical-bytes stage. It runs the warnings stage, so the compiler
  reports warnings, and the warning cases are cases of the compiler too
  (Sections 7.6, 18.5). The other reading, the warnings stage left
  out as well, would take the warning cases away from the compiler.
- **What it changes.** Sections 7.6, 18.1 and 18.5.

### A.19. Combining checks: `all_firing` and `any_firing`

- **Decided** (2026-12-16). Two operators, `all_firing` and
  `any_firing`, over check references only; two or more, in order, no
  two equal; `1` or `0` per key; keys joined one to one; a named check
  that has never evaluated the key gives `none`; the condition is
  `above 0.5`.
- **Nesting goes through named checks.** "a and (b or c)" is two checks:
  `b_or_c`, and `all_firing(a, b_or_c)`. The arguments are never nodes.
  The intermediate check is a check like any other.
- **Detection is separate from notification** (decided 2026-12-16).
  Every check writes `AlertChanged`, an intermediate one included: the
  checks that read it, and the explanation of a decision, need the fact.
  What a check's alert does beyond that is its **severity**, which every
  check declares:
  - it is REQUIRED, with no default: a config file (Section 21) that
    leaves it out, or misspells it, is refused;
  - it is one of a closed, ordered list: `critical` > `warning` >
    `info` > `silent`;
  - `silent` is a check that writes `AlertChanged` and never notifies:
    the severity of an intermediate check;
  - it is outside the check's identity: it is not in the definition
    that is hashed, so changing it does not make a new check. It is
    loaded from the config as a fact of the log;
  - it is never inferred from references: a check does not go quiet
    because another check reads it.

  This document covers detection only. The severity, its fact and what
  routing does with it have their own decision record to come. A warning
  for the double notification is reserved: a check over `all_firing` or
  `any_firing` that reads a check that is not `silent` (GRG0604, Section
  13.6).
- **A check is OK from its first evaluation of a key** (decided
  2026-12-16). The options were: (a) no value until every named check
  has recorded a change of its alert, under which `any_firing(a, b)`
  says nothing while `a` fires and `b` has never fired; (b) a check is
  OK for a key from the first sample it evaluated for it, and has no
  value only for a key it has never evaluated (chosen); (c) every check
  records its first OK as a fact. (b) needs no new fact: the state
  follows from the samples in the log, and a reader sees it after the
  same event, by the topological order. Cost: a reader has an arrival
  that is not a decision, the first evaluation of a group (Sections 6.3,
  9.11). `decision` reads the same way, so one check read through
  `decision` and several read through these operators agree.
- **No exclusive or, and no `not`,** for now. The decision above makes
  `not` well defined: "not firing" is OK, which has a meaning from the
  first evaluation, and never evaluated stays `none`. It stays out all
  the same, until a use needs it.
- **This draft's numbers and choices.** At most 8 references (as `by`
  and `on`); one new code, GRG0208, for the rules of the list; a named
  check's key schema is compared with the first's (GRG0302); on time
  advance the node emits only while its value is `1`, as `decision`
  does. A named check's state, once it has one, never returns to never
  evaluated, even when the keys of the group are dropped: the alert is
  then OK. A check that starts knows nothing of what a named check
  evaluated before; it has a state for it from that check's next
  evaluation (Section 6.7).
- **What it changes.** Sections 6.3, 9.11, 9.12, 9.14, 10.1, 13.3 and
  13.6.

## Appendix B: Rationale

### B.1. Why not PromQL

PromQL is built for asking a question at a moment. Its lookback of 5
minutes, its staleness markers and `rate`'s extrapolation to the edges
of a window all assume an evaluator that looks at stored data at a
wall-clock instant. A check here is evaluated as each event arrives, in
data time, and must say what it remembers. Adopting PromQL would mean
either evaluating it by polling, which is what gregoreo exists to
remove, or giving a familiar syntax different semantics, which is worse
than a new syntax: a reader would trust the look of a rule and be wrong
about what it does.

So PromQL lives in one place, the `query` process, where it is tested
against Prometheus and VictoriaMetrics. The check language is tested
against its own reference and its replay. A translator from a subset of
Prometheus rules stays possible, and it can refuse what has no
equivalent instead of approximating it.

### B.2. Why not a step grid

An aggregation across series could be evaluated on a grid: every 15 s,
take each series' latest value and combine them, each step closed by
the watermark. That is predictable, and comparable with PromQL step by
step. It was rejected for two reasons:

- it adds at least one step of latency to every decision, in a system
  whose point is to decide when the sample arrives;
- it adds a second notion of time, the grid, beside the samples' own.

Continuous aggregation has one cost, and the language shows it instead
of hiding it: contributions come from different moments. The evidence
lists each with its timestamp, staleness is a stated parameter processed
at a fact, and a debounce smooths what skew can cause.

### B.3. Why a tree first

A text syntax is friendlier to write. But its grammar, its error
messages and its formatting would all have to exist before one operator
was proven. The tree is what is validated strictly, fuzzed, versioned
and hashed; it is the contract every later syntax targets. With the tree
first, there is never a second semantics: a syntax is a front end, and
a check means what its tree means.

### B.4. Why operators and not check types

Each check type is a second copy of everything a check needs: a config
grammar, a definition, a state codec, fuzzed decoders, equivalence
machines, and a second semantics to explain on call. One series phase machine,
fed by a stream that operators compute, keeps "how an alert waits, fires
and resolves" in one place, and makes "an alert is a view over the log"
literal: the tree is the view, the condition the predicate, the series phase
machine the debounce.

### B.5. Why the standard is the test input

Two implementations of one specification agree only on what something
checks. A prose standard with a separate test suite drifts: the suite
becomes the real specification, and the prose a comment on it. Here the
examples a reader learns from are the cases an implementation must
pass, so the document cannot say one thing while the tests hold
another, and a behaviour with no case is visibly untested.
