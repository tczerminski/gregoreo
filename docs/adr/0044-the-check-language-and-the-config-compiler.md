# 44. The check language and the config compiler

- Status: Accepted as direction; every part planned but the ingest port
  (Decision 7). The one check type it builds on is implemented
  ([0043](0043-one-check-type.md)).
  Amended by [0065](0065-one-directory-per-process.md): adapters live at
  `gregoreo/<process>/adapters/<name>/` (Decision 7). Amended 2026-12-23 by
  [0075](0075-a-log-reader-and-a-log-writer.md): `tenant_log.py` is split
  ("Order"). Amended 2026-12-24 by
  [0079](0079-the-ingest-port-is-a-stream-of-facts.md): the port exists and
  takes samples, and what goes through it is a "reported fact", no longer a
  "submission" (Decision 7). Amended
  2026-12-25 by [0038](0038-problems-are-facts.md): `DeliveryFailing` is now `DeliveryFailed`.
  Amended 2026-12-28 by [0090](0090-checks-are-defined-with-a-command.md): a definition is refused at
  the port, and before that by the command (Decision 6), and the port takes bundles of checks (Decision 7).
- Date: 2026-12-13
- Builds on: [0043](0043-one-check-type.md) (one check type, the phase
  machine every check ends in)
- Refines (planned): [0005](0005-data-time-in-checks.md) (absence becomes
  decidable in data time, through the watermark),
  [0032](0032-serve-and-query-are-separate-processes.md) (PromQL lives
  only in `query`; the analyzer's data-aware level is a process of its own;
  escalation timeouts become checks over delivery facts, timed by
  wall-clock ticks that `deliver` reports),
  [0033](0033-remote-write-ingestion.md) and the strict order of samples
  per series (late samples, through the watermark),
  [0029](0029-retention-ttl-per-tenant.md) (TTL drops decided by
  `compact` and reported to `ingest`)
- Related: 0045 (planned: explain and the shard explorer, which fixes the
  evidence contract every operator meets)

## Context

An external review put it plainly: gregoreo's checks are too simple to
prove its central claim, that an alert is a materialized view over the
log. A threshold over one series' raw samples is the easy case. The real
test is what alerting rules actually say:

- **rate over a window**: "requests per second", "errors in the last 5
  minutes", with counter resets;
- **aggregation across series**: `sum by (service)`, and ratios such as an
  SLO's error ratio (errors over requests, per key);
- **absent()**: "this series stopped reporting".

ADR 0043 made `threshold` the only check type. That keeps the phase
machine (PENDING, RESOLVING, debounce) in one place, but it is not enough
on its own: none of the three above can be written as a threshold over
raw samples.

Three problems gregoreo already has share one cause, time passing with no
events:

- late and out-of-order samples: today every series is kept in strict
  order, so vmagent must run with `-remoteWrite.queues=1` (ADR 0033,
  docs/gotchas.md);
- absent(): ADR 0005 left absence out of checks, since data time does not
  move without data;
- escalation timeouts: "not acknowledged in 15 min" needs time to pass
  while nothing arrives.

They are not the same time, though. The first two are about how much
*data* has arrived (data time); the third is about how much time has
passed *for people* (the wall clock). Decisions 4 and 5 answer them with
two distinct facts in the log.

And config validation is a list of checks that each raise on the first
error (`gregoreo/config.py`). Once checks are programs (operators over
events, with a graph between them), validating them is program analysis.

## Decision 1: our own rule language, derived from gregoreo's model, not PromQL

### PromQL lives in exactly one place: `query`

The `query` process (the Grafana read path, the Prometheus query API; ADR
0032) speaks PromQL: full PromQL as the target, a popular subset first. No
other process parses PromQL. Checks have their own language.

VictoriaMetrics and Prometheus are the differential oracle for `query`'s
PromQL; the check language is tested against gregoreo's own reference
(the Python version, ADR 0036) and its replay. So the two languages are
tested independently, each against its own reference. A check's derived
values may later be exposed to `query` as series, but that is optional,
not required.

Compatibility is kept where it pays: at ingest (remote write, ADR 0033)
and on the read path (the Grafana query API in `query`). Not for checks.

Options:

- **PromQL for checks.** It gives migration for free (existing rule files
  work) and VictoriaMetrics as a second oracle for checks too. But PromQL
  is built for querying at a moment: a 5-minute lookback, staleness
  markers, and `rate`'s extrapolation to the window's edges all assume an
  evaluator that looks at stored data at a wall-clock instant. A check
  here is evaluated as each event arrives, in data time, and has to say
  what it remembers. Adopting PromQL would mean either evaluating it the
  way vmalert does (the poll gregoreo exists to remove, ADR 0014) or
  giving familiar syntax different semantics, which is worse than a new
  syntax.
- **Our own language (chosen).** Each rule of it follows from a property
  of the model (below). Importing a subset of Prometheus rules through a
  translator stays possible: a translator can refuse what has no
  equivalent instead of approximating it silently.

### A check is a pipeline of operators ending in the threshold phase machine

A check is a pipeline of operators over log events, ending in a condition
plus the threshold phase machine with its debounce (ADR 0043). That keeps
one check type: new expressiveness comes from operators, not from new
check types. And "alert = materialized view" becomes literal: the
expression is the view, the condition is the predicate, the phase machine
is the debounce.

### Each rule of the language comes from a property of the model

| property of gregoreo | rule of the language |
|---|---|
| evaluation on sample arrival | the language says what happens when an event arrives: closer to complex event processing (CEP) than to queries |
| data time and deterministic replay (ADR 0005) | no wall-clock functions; time comes only from samples, the watermark and wall-clock ticks, all facts in the log |
| decisions are facts with evidence | every operator produces evidence in the explain format (ADR 0045, planned) |
| bounded writer memory | every operator declares its state per key, so a check's cost is known at load and a check over budget is refused |
| identity = content hash (ADR 0026) | a canonical expression tree, whose normalized hash is the check's identity |
| one writer per tenant | an expression cannot cross a tenant |
| debounce as `Samples` or `Duration` (ADR 0043) | every window has the same two forms |

### Form: a JSON expression tree first, text later

The first form is a JSON expression tree: strict validation, fuzzing,
versioning and hashing all come with it. A text syntax comes later as
sugar that compiles to the same tree, so there is never a second
semantics. Operators are designed before syntax, each with:

- its data-time semantics (what an arriving event does, what time does);
- its state bound (per key, declared);
- its evidence shape (what it contributes to an explanation).

The starting operator set:

- `increase` / `rate`, with counter resets;
- `ratio` with a key (the SLO error ratio);
- `absent`.

Later, **smoothing** (for example a dip tolerance, "n of the last m
samples above") is an operator too: a derived series a threshold reads,
not a second check semantics. That is where the tolerance `n_of_m` had
goes (ADR 0043, option 3).

Options were a text syntax first (friendlier to write, but its grammar,
its error messages and its formatting all come before a single operator
is proven) or the tree first (chosen: the tree is the contract every
later syntax targets, and it is what gets hashed, versioned and fuzzed).

## Decision 2: WAL events are check inputs too, not only samples

A check's input can be any event in the log, not only samples:

- **decisions of other checks** give composite alerts and inhibition;
- **delivery facts** give escalation: "not acknowledged in 15 min" becomes
  a check, so escalation stops being a separate mechanism;
- **problems** (`CheckQuarantined`, `DeliveryFailing`, ADR 0038) let
  gregoreo alert on itself;
- **`ConfigApplied` and `SeriesDropped`** give change audits.

Options were escalation, inhibition and self-alerting as separate
mechanisms, each with its own rules, state and tests (the usual split
between a rule engine and an alert manager), or checks over facts
(chosen): one phase machine, one evidence format, one replay, and
escalation becomes something a backtest can show.

Consequences that come with it:

- **The check graph must be a DAG**, and a cycle is refused at load.
- **Within a batch, evaluation is stratified** in topological order, as in
  Datalog: deterministic, and no loops.
- **Every event type has a defined data time.** A decision inherits its
  causing sample's time.
- **Event schemas are a versioned public API**, since checks now read them.

## Decision 3: continuous aggregation across series, with explicit staleness

Options:

- **A step grid, as in PromQL**, each step closed by the watermark.
  Predictable, and comparable with PromQL's answers step by step. But it
  adds at least one step of latency to every decision, and a second notion
  of time (the grid) next to the samples'.
- **Continuous, recomputed on every sample (chosen).** Natural for
  evaluation on arrival, and it keeps detection at milliseconds.

**Incremental.** An aggregating operator keeps each series' contribution;
a new sample subtracts the series' old contribution and adds the new one,
in O(1), whatever the number of series.

**Staleness is explicit**, a per-check parameter in data time, for example:

```json
{
  "stale_after": "2m"
}
```

A series drops out of an aggregate when the tenant's data time minus its
last sample exceeds it. The drop is processed when tenant time advances,
so it is deterministic and replays the same. The evidence names it
("series X left the sum at T, silent for 2m"). Options were PromQL's
implicit 5-minute lookback (a constant nobody chose for this check) or a
parameter the check states (chosen).

**Event-time skew is shown, not hidden.** Contributions can come from
different moments: one series' newest sample may be older than another's.
The evidence lists each contribution with its timestamp, and debounce
smooths transient spikes such skew can cause.

## Decision 4: the watermark

**Definition:** a fact in the log saying "the tenant's data time has
reached T; no samples older than T minus the allowed lateness are
expected".

It answers how much *data* has arrived, the question behind two
problems:

- late and out-of-order samples (today: strict order, vmagent with
  `queues=1`);
- absent().

The watermark decides that a series is absent while the tenant's data
time moves on without it; a wholly silent tenant has no data time moving
at all, so noticing it needs the wall-clock ticks of Decision 5.

Because the watermark is a fact in the WAL, replay stays deterministic:
a replay sees time advance at exactly the records where live did. The
precedent is Flink's and Beam's watermarks.

Its own ADR and a benchmark are planned: vmagent with `queues>1` against
503s, measuring refused samples, changed decisions, and latency against
the allowed lateness.

## Decision 5: wall-clock ticks

Escalation ("nobody acknowledged in 15 min, page the next person") is
about how much time has passed for people, which data time does not
measure: a tenant whose senders stopped has no data time moving at all,
and that is exactly when someone must be paged.

**Definition:** a fact in the log saying "the wall clock read T".
`deliver` reports a tick to `ingest` periodically, for example every
10 s per tenant, and `ingest` writes it like any reported event.
Escalation is a check over delivery facts whose time comes from these
ticks, never from a timer.

Where the wall clock may decide, in three layers:

- **Principle.** The wall clock may decide only *which facts are written
  to the log*: admitting a sample at the gate (the admission window: too
  old for retention or too far in the future, ADR 0029), a TTL
  `SeriesDropped`, a wall-clock tick from `deliver`. Every *decision*
  computed from the log (check phases, alerts, notifications) reads no
  clock. A check may see wall time only as the content of a fact (a
  tick's T, the `at` of a `SeriesDropped`), never as a clock reading.
  What was written is in the WAL, so replay sees exactly the same input
  and decides the same. Storage is not decision: the read-side retention
  bound (`latest` and `read_series` cut at wall clock minus the TTL, so a
  live store answers as a restarted one does, ADR 0029) and RAM eviction
  read the clock, and change no decision.
- **Today.** `ingest` itself decides the TTL series drop at a roll
  (`_retain` in `application/store.py`): it drops series whose newest
  sample is older than wall clock minus the TTL and records
  `SeriesDropped`, and a check resolves a firing alert on that fact
  (`Cause.SERIES_DROPPED`), stamped with the fact's wall-clock `at`. The
  same pass deletes segments by the TTL, and `ingest` evicts samples from
  RAM by the clock. The drop follows the principle (the clock decided a
  fact), but all three are a temporary exception to the target below:
  wall-clock work inside the writer other than its gate.
- **Target (planned, 2026-12-13).** TTL series drops, segment deletion
  by the TTL and RAM eviction leave `ingest` for `compact`, which decides
  them by the wall clock and reports the drops to `ingest`, the single
  writer (ADR 0032), which records `SeriesDropped` as a fact: the same
  pattern as `deliver`'s ticks. The read-side bound belongs to whoever
  serves reads, `query`. What stays in `ingest` is the admission gate and
  the `at` stamp on the facts it writes; the stamp keeps to the
  principle, since there the clock decides only the content of a fact
  being written. Otherwise the wall clock lives only in the edge
  processes: `deliver` for human time, `compact` for storage time.

Options:

- **A timer in `deliver`.** Simple, and where the clock already is. But
  an escalation decided by a timer is not in the log, so it cannot be
  replayed, backtested or explained like any other decision, and
  escalation would be a second mechanism next to checks.
- **Escalation timed by the data-time watermark.** One fact kind fewer,
  but the wrong clock: no samples is not the same as no time. A silent
  tenant would never escalate.
- **Wall-clock ticks as facts (chosen).** No check reads a wall clock:
  the clock decides only which facts are written, and a check sees a
  tick's time as the content of a fact (ADR 0032 holds). Escalation is a
  check with phases and evidence (Decision 2 holds); replay and backtest
  of escalation are deterministic, because the ticks are in the WAL. The
  cost is small extra WAL records, about one per 10 s per tenant, and an
  escalation's precision is one tick interval.

So there are two distinct facts about time:

| fact | measures | used by |
|---|---|---|
| watermark | how much data has arrived (data time) | late samples, `absent` |
| wall-clock tick | how much time has passed for people (wall clock) | escalation, "nobody acknowledged" |

The principle behind both: anything that influences a decision is a fact
in the log, the wall clock included.

## Decision 6: the config compiler (analyzer) and its process

Validation becomes program analysis: cycles, the state budget, staleness,
checks that can never fire. That is a compiler's job.

**A pure analyzer library** (no IO) returns *all* diagnostics at once,
compiler-style. Each diagnostic has:

- a stable code (for example `GRG0102`);
- a severity (error, warning, info);
- a location (the file plus a JSON pointer);
- a message, a hint, and a link to the ADR behind the rule.

This replaces today's raise-on-first-error config loading. Options were
keeping the first error (simple, but a config with five mistakes takes
five round trips through CI) or all diagnostics (chosen).

**`ingest` still refuses an invalid definition**, at the port with code 16, through the same
library: the single writer never trusts validation done outside it. Before that
the command that defines checks refuses it, and names the file (ADR
[0090](0090-checks-are-defined-with-a-command.md)). One implementation of the rules, used in
two places. (Amended 2026-12-28: a config has no checks, so none is refused at load.)

**Two levels:**

- **Static, with no data:** syntax, types, cycles, the state budget. Fast
  enough for CI on every pull request.
- **Data-aware, as its own process reading only the logs** (ADR 0032: the
  writer's log and the audit log in, nothing written): matchers that match
  nothing, cardinality and cost estimates, and the backtest.

**The backtest.** Replay the WAL with a *proposed* config and diff its
decisions against the recorded ones: "this change would have added 12
alerts and removed 3 over the last 7 days". Each differing episode is
shown in the evidence format. Deterministic replay is what makes this
possible; promtool only tests synthetic series. It is the project's
differential testing turned toward operators.

**GitOps output:**

- SARIF, a standard format that GitHub shows as pull-request annotations,
  with no dependency in the core;
- CLI exit codes;
- pull-request comments and issues through an output adapter, whose
  dependencies are isolated under `gregoreo/adapters/` and explicit in
  config.

## Decision 7: one ingest port

`ingest` is the log's single writer (ADR 0032). It gets **one inbound
port**, in the hexagonal sense: reported facts of a few kinds go in, and
each is either written to the WAL or refused, with the reason. The kinds:

- samples;
- what `deliver` has sent, and that it could not (ADR 0079);
- check definitions;
- wall-clock ticks from `deliver` (Decision 5);
- TTL drops from `compact` (planned, Decision 5);
- later, acknowledgements.

Each kind has its own validation: the admission gate for samples, the
analyzer (Decision 6) for definitions. Nothing reaches a check except
through this port and the log.

**Inbound adapters translate a protocol into reported facts.**

- Samples: Prometheus remote write 1.0 (`POST /api/v1/write`, exists),
  the Prometheus text format (`POST /api/v1/import/prometheus`, the path
  VictoriaMetrics uses, exists), and the in-process Python API
  (`store.append`, exists); gRPC, OTLP metrics, Kafka or files are
  planned.
- Definitions: files in a repository, i.e. GitOps (the config directory
  read at start, exists); a CLI, an HTTP API and gRPC are planned.

Adapters with dependencies (gRPC, Kafka) live isolated under
`gregoreo/adapters/<kind>/<name>/` and are enabled explicitly in config,
like the output adapters; the core stays free of dependencies.

**A definition takes effect from its fact.** An accepted definition is a
fact in the WAL, written through the single writer; the check applies
from that fact's LSN, so a replay switches it on at exactly the same
record. A refused one returns the analyzer's diagnostics and writes
nothing. Whether a newly loaded check also evaluates history before its
LSN is open: that is the backtest's job (Decision 6), and how its result
would reach live state is not decided.

Options:

- **An entry point per protocol, each writing on its own.** Rejected:
  every entry point repeats the validation, and one that forgets a rule
  bypasses the gate.
- **Two ports, one for samples and one for definitions.** Rejected: the
  same single writer and the same outcome (facts or diagnostics), so a
  second port only splits the gate in two.
- **One port that takes reported facts of several kinds (chosen).** One
  gate, one outcome shape, and a new protocol is an adapter, not a new path
  into the log.

**Amended 2026-12-24** (ADR
[0079](0079-the-ingest-port-is-a-stream-of-facts.md)):

- **The port exists**, on a Unix domain socket, and takes samples. The other
  kinds are planned. (Amended 2026-12-28: it takes deliveries too, ADR
  [0082](0082-delivered-names-its-notifications.md), and bundles of checks' definitions and removals, ADR
  [0088](0088-the-port-takes-bundles-and-no-fact-is-accepted-twice.md). HTTP beside it has ended, ADR
  [0080](0080-the-gateway.md).) Its protocol is a stream of frames
  ([port.md](../../gregoreo/facts/docs/port.md)). HTTP still goes beside it,
  into the same `append_batch`, until a gateway takes HTTP over and becomes a
  client of the port. The adapters for gRPC, OTLP or Kafka are then such
  clients too, not modules of `ingest`.
- **"Reported fact" replaces "submission".** The two words meant one thing:
  ADR [0067](0067-facts-form-a-causal-dag.md) had already named the fact that
  comes from outside *reported*. A submission was also easily taken for the
  message that carries it, which holds many facts and is not taken or refused
  as a whole. That message is a *frame*. The older text of this decision is
  changed to the new word; ADRs 0020 and 0059 still say "submission" and mean
  a reported fact.

## Decision 8: the check contract

A check is a pure, in-memory function: `(state, event) -> (new state,
decisions)`. No I/O, no clock, no randomness, no threads. Its time comes
only from facts (sample timestamps, the watermark, wall-clock ticks).
Its whole input is in the log; its whole output is its state and its
decisions. That is what makes replay, backtest and explain give the same
answer as the live run.

The same contract binds future Wasm plugins at decision points and the
Rust port: there it is the boundary for differential testing, where the
Python checks are the oracle fed the same events.

How it is held. Options:

- **Review only.** Rejected: a contract that holds until the first busy
  review.
- **A denylist of imports (`time`, `random`, `os`, ...).** Rejected: a
  denylist is always incomplete. `uuid` reads the clock and randomness,
  `secrets` randomness, `logging` the clock; a module nobody listed
  passes.
- **An allowlist of imports, enforced by a test (chosen).**
  `tests/test_check_purity.py` scans every module under
  `gregoreo/domain/checks/`, recursively, with `ast`. It follows every
  gregoreo module they reach (`from X import Y` follows X, and X.Y when Y
  is a module), and the `__init__.py` of every ancestor package down
  from `gregoreo/domain/`, since Python runs those on import. It fails
  naming the module, the import and this ADR when an import is not on
  the list. It also refuses, as a name or an attribute, what loads or
  runs code past an import statement, or reads a file: `__import__`,
  `importlib`, `__builtins__`, `builtins`, `eval`, `exec`, `compile` and
  `open`. An AST scan, not import-linter: the same rule without a
  dependency, and it sees imports inside functions and under
  `if TYPE_CHECKING:` too. `gregoreo/__init__.py`, the library's facade,
  is not scanned: it imports the store, and nothing a check calls goes
  through it.

The allowlist today: `abc`, `bisect`, `collections.abc`, `dataclasses`,
`enum`, `hashlib`, `json`, `math`, `struct`, `typing` and
`gregoreo.domain.*`. An import is not the whole contract (a pure module
can still keep a global), but it is the part a test can hold cheaply.

## Order

1. The shard explorer and explain (ADR 0045, planned), which fixes the
   evidence contract.
2. The backtest, early: data, tests and quality are what the project
   lives on.
3. The watermark and late samples (their own ADR and a benchmark).
4. Splitting `store.py` and `tenant_log.py`. (`tenant_log.py` is done,
   2026-12-23, ADR [0075](0075-a-log-reader-and-a-log-writer.md); `store.py`
   is still due.)
5. The check language's operators, with the static analyzer.

## Consequences

- One check type stays (ADR 0043). New expressiveness comes from
  operators, not from new check types.
- Formats, event schemas, the expression tree and diagnostic codes are
  versioned contracts.
- The evidence format becomes the contract every operator meets.
- ADR 0005's "a series stopped reporting is not a check" holds until the
  watermark exists; with it, absence is decided in data time, from a fact
  in the log, and replays the same.
- Escalation becomes a check over delivery facts, timed by the
  wall-clock ticks `deliver` reports (Decision 5); `deliver` still sends.
  The wall clock decides only which facts are written to the log, and no
  decision computed from the log reads it; a check sees wall time only as
  a fact's content (ADR 0032's amendment of 2026-12-13, with its note of
  the same day). TTL drops, segment deletion and RAM eviction leave
  `ingest` for `compact` and the read-side bound goes to `query`
  (planned), so the gate and the `at` stamp stay `ingest`'s own
  wall-clock uses.
- Every check obeys the check contract (Decision 8), held by
  `tests/test_check_purity.py`; so will Wasm plugins and the Rust port.
- Definitions, like samples, enter through the one ingest port
  (Decision 7) and take effect from the LSN of their fact.
- Strict order per series (ADR 0033, docs/gotchas.md) stays until the
  watermark's own ADR decides allowed lateness.
- Checks are not portable to or from Prometheus as written; a translator
  for a subset of rules stays possible.
