# 66. Names in the code are the glossary's terms

- Status: Accepted;
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`
- Date: 2026-12-18
- Amends: [0064](0064-a-check-has-no-type-and-a-removed-check-is-removed.md)
  (its rename list: "`ThresholdState` becomes `CheckState`" is superseded
  here), [0048](0048-domain-driven-design.md) (one language: a glossary
  header's code name is the identifier)

## Context

ADR 0048 asks for one language: a domain term has one name, the same in
code, docs and answers, with no synonyms. The code and the glossary had
drifted apart:

- **ADR 0064's rename list collided.** It renamed `ThresholdState` to
  `CheckState`, but `CheckState` already exists: the enum `ok`,
  `pending`, `firing`. Carried out literally, two classes would have
  shared one name.
- **The glossary's terms differ from the code's names.** The glossary
  speaks of an *alert*, an *alert state*, a *check state* and a *series
  phase*; the code had `AlertState` (one group's alert, not its state),
  `ThresholdPhase`, `ThresholdState` and `ThresholdCheck` for the one
  kind of check, and `Check` for the protocol every deciding projection
  follows. A reader translating between the two is reading synonyms.
- **`CheckState` carries two concepts.** An alert's state is `ok` or
  `firing` and never `pending` (ADR 0028); a series' outward state can
  be `pending`. One three-valued enum serves both, so an alert in
  `pending` is representable although it never happens.
- **Helper and outside classes describe other classes' state.** The
  check's state (live, quarantined, dead) is `Section`, a class beside
  the view, and a series' state bound was the `SeriesState` protocol, a
  protocol with one implementation since ADR 0043.

## Options

1. **Keep the code's names and document the mapping** in the glossary
   ("alert state: see `CheckState`"). Cheap, but a mapping is a pair of
   synonyms, which ADR 0048 forbids, and every reader pays for the
   translation.
2. **Rename the code to the glossary's terms (chosen).** One commit per
   rename, after the moves of ADR 0065, so git still sees every moved
   file as a rename. No stored byte changes, because no class name is
   stored except an error's type name in `ErrorValue` (see Consequences)
   and the state codes are explicit tables.

## Decision

- **The renames, in this order**, one commit each:

  | step | old | new |
  |---|---|---|
  | 1 | `Check` (the protocol a store tells checks from other projections by, with `isinstance`) | `DecidingProjection` |
  | 2 | `AlertState` (one group's alert: its state and a series of the group that shows it) | `Alert` |
  | 3 | `SeriesState` (the protocol bounding `SeriesCheck[S]`) | removed; `SeriesCheck`'s type parameter is bound to the concrete series state class (`SeriesCheck` itself later folded into `Check`: see the third amendment) |
  | 4 | `ThresholdCheck` | `Check` |
  | 4 | `ThresholdPhase` | `SeriesPhase` |
  | 4 | `ThresholdState` | `SeriesState` |
  | 4 | `facts/domain/checks/threshold.py` | `facts/domain/checks/check.py` |
  | 4 | `config.py`'s `_threshold_check` | `_parse_check` |

  Why this order: each new name is free before the step that takes it.
  Step 1 frees `Check`, step 3 frees `SeriesState`, and step 4 takes
  both, so no two classes ever share a name in between. The protocol
  stays a protocol: test doubles that decide without being a
  `Check` pass `isinstance` through it (`SeriesCheck` when this was
  written; see the third amendment). Not renamed: string values
  and keys on the wire and on disk (`"ok"`, `"pending"`, `"firing"`,
  `"dead"`, `"section"`, the config's `"type": "threshold"`), the code
  tables `STATE_CODE`/`CODE_STATE` and `PHASE_CODE`/`CODE_PHASE`, and
  `threshold`, the check's parameter.
- **The alert state is two-valued** (carried out by the changes that
  follow the renames): `Alert.State` is `ok` or `firing`, nested in
  `Alert`, because an alert is never pending (ADR 0028) and an illegal
  state is then unrepresentable. Decoders refuse code 1 for an alert's
  state. Stored bytes are unchanged, because the state codes are
  explicit tables (`ok` 0, `firing` 2). A series' outward state is asked
  of its `SeriesPhase` (`SeriesState.firing`: the phase is firing or
  resolving), and today's three-valued `CheckState` is deleted. A
  three-valued series state comes back only if a measured use needs it,
  and then nested in `SeriesState`.
- **The check state is `Check.State`** (today's `Section`: live,
  quarantined, dead; values and HTTP keys unchanged), nested in `Check`.
- **Code style: inner types and closures.** Use nested types and
  closures wherever they fit; no helper or outside class that describes
  the state of another class. A type that is one class's state lives
  inside that class (`Alert.State`, `Check.State`, `Deliverer.State`,
  `Journal.Tail`); a function used by one function only is a closure
  inside it, not a module-level helper. A function shared by several, or
  a domain function an outer layer calls across the layer boundary
  (`audited`), stays at module level. Reviewers flag violations in new or
  touched code; existing code elsewhere is not rewritten in passing.
- **A glossary header's code name is the identifier**, from now on:
  "Series phase (`SeriesPhase`)" names the class a reader can search
  for, never a paraphrase.
- **The check is the extended finite state machine (eFSM) it already
  is**, said in those words: `SeriesPhase` is the finite state;
  `SeriesState`'s window (`since`, `count`) and its last seen time are
  the extended variables; the debounce, the resolve debounce and
  `max_gap` are the guards; the transition table is `TRANSITIONS` with
  its `PhaseEdge`s in `facts/domain/checks/phases.py`, the one place the
  transitions live. Wording only: no behaviour changes.
- **Acronyms in CapWords names are all capitals**, as PEP 8 says
  ("HTTPServerError is better than HttpServerError"): `HABatch`,
  `HAConfig`, `HAConfigApplied`, `HAConfigEntry`, `HALeaderChanged`,
  `HALeaderEntry`, `HALeaders`, `TTLDropEntry`, `WALCorrupted`, and
  `UDSNotifier` when it exists, not `HaLeaderChanged`, `WalCorrupted`,
  `TtlDropEntry`. A rename of its own, with no behaviour. The rule covers
  code names, docs, glossary headers and the event-storming map only;
  stored and wire strings (snake_case kinds, codes) stay as they are.

## Consequences

- No stored byte changes: the state codes are explicit tables, and no
  class name is stored except an error's type name in `ErrorValue`.
  Snapshots, the WAL, the audit and the HTTP answers read and write the
  same bytes before and after.
- That one exception follows a class name by construction: an error
  recorded in a fact (`ErrorValue.type`, in `CheckQuarantined` or
  `DeliveryFailing`) holds its exception's type name. It is matched
  once, against `DecisionMismatch` (`ingest/application/deciding.py`,
  `inert`), which keeps its name; everywhere else it is only shown. A
  renamed exception would record its new name from then on, and none of
  the renamed classes can reach these facts in practice: `WALCorrupted`
  is raised by the WAL reader, which neither a check's `apply` nor a
  notifier calls. No data directory is deployed (ADR 0042).
- The config's `"type": "threshold"` stays until checks are submitted as
  facts (ADR 0064), which drops `type` along with the next definition
  format.
- Docs and the comments in `gregoreo/` that said "threshold check" for
  the one kind of check now say "check"; where "threshold" names the
  config's `"type"` it stays.
- ADR bodies of earlier dates keep the names of their time; this ADR is
  where the old names map to the new ones.
- A wrong name found later is renamed everywhere in a change of its own,
  never documented as a synonym.

## Amended 2026-12-19: the closure rule is held by a test

Held by reviewers alone, the closure rule leaked: each single-use helper
looked harmless on its own, and 169 had accumulated. Decided: a test holds
it, `tests/test_code_style.py`, an AST scan of every `*.py` under
`gregoreo/`; every helper it found was folded on the same branch, with no
allow-list.

- **The rule, exactly.** A candidate is a `def` or `async def` named with
  one leading underscore (not a dunder), directly in a module body or a
  class body; a `def` under a module-level `if` or `try` (a definition
  chosen at import) is not one. A reference is any `ast.Name` or `ast.Attribute` with that
  name, or an import of it, anywhere in `gregoreo/`; recursion is not a
  caller. A candidate whose every reference lies in the body of one and the
  same function F of its own module (a function nested in F counts as F),
  none at module or class level, in a decorator, a default value or an
  annotation, is folded into F as a closure. A candidate with no reference
  is dead code and is removed.
- **References are resolved, not matched by name** (see the second
  amendment below). Matching first went by name, conservatively: a
  same-named attribute anywhere counted as a reference.
- **Exemptions by rule, never by name:** a decorated candidate; an
  override, a method another class of its own inheritance tree defines too
  (a base, a subclass or a Protocol hook; first matched by name across
  every class, see the amendment "overrides follow inheritance" below); a
  method a class in `tests/` overrides,
  directly or through other test classes, found by inheritance with each
  base matched by its simple name (a seam a test hooks into); a candidate
  referenced from more than one function, from module or class level, or
  from another module.
- **Chains** (a helper whose only caller is another single-use helper)
  fold into the outermost caller as sibling closures at one level, ordered
  as the phases the outer reads in, never nested deep; a long outer gets
  phase comments.
- **A closure reads the outer scope.** It takes as parameters only what
  varies per call, not what the outer already holds; `nonlocal` only where
  the outer truly accumulates. A value is passed, with a comment, only
  where reading it late would read the wrong one: the closure is defined
  in a loop, or it runs later than a rebind whose per-iteration value it
  needs. A closure called at once, while the value it reads is still the
  one it means, reads it from the outer scope.
- **The cost: one function object per call of the outer.** On the write
  path the outers that build closures, and how often:
  - once per sample: `Deciding.decide`'s two (`_deciding`, `_batch`);
  - once per event dispatched: `TimeSeriesStore._dispatch`'s three
    (`_bystanders`, `_touch`, `_apply_to`);
  - once per remote write request: the decoder's five (`_expect`,
    `_sample`, `_time_series`, `_label`, `_string`);
  - once per item the writer takes: `Writer._handle`'s two (`_fail`,
    `_run_posted`);
  - once per batch: `Writer._handle`'s two more (`_gather`, `_part`, below
    its return for a posted item),
    `TimeSeriesStore.append_batch`'s `_bounds` and `encode_events`'
    `_encode_entry`;
  - once per delivery round: `TimeSeriesStore.deliver`'s two (`_forget`,
    `_retain`) and `_deliver_round`'s two (`_record_round`,
    `_delivery_fact`);
  - once per compaction job started: `Compactor.maybe_start`'s eight (six
    steps, the `run` each `_step` wraps, and the build's done callback),
    defined below its early returns, so a batch that starts no job pays
    nothing.

  Where only a rare branch calls them they are defined in it, so an
  in-order sample pays nothing: `CanonicalOrder.place`'s `_fail` and
  `_check_order` in the decision case, `RecordBatch.record`'s `_is_duplicate` and `_bits` for
  a sample not after its series' last. Where a closure would run once per
  sample or per record for little, it is inline instead:
  `HABatch.decide`'s leader lookup and `TenantLog.append_encoded`'s
  definitions and catalog append. `tests/test_code_style_scenarios.py`
  pins the closures of the per-sample outers, the rare-branch ones,
  `append_encoded` and `maybe_start`. Measured in CPython: about 55 ns a closure, and
  `Deciding.decide`'s under 0.5% of a sample's cost; the others are not
  measured on their own. ADR 0022 makes the Python reference readable
  first and leaves speed to Rust, which this rule does not bind
  (ADR 0065).

## Amended 2026-12-19: the guard reads its references from mypy

Matching by name was conservative in the wrong direction: `self._run` in
one class kept another module's `_run` from being flagged, and each fold
exposed helpers that a same-named attribute had hidden, so the exemption
counts moved with every fold. Receiver heuristics (`self._x` reaches only
methods, `<module>._x` only that module) narrowed it and still guessed.

Decided: the guard takes its references from the type checker. `mypy
--export-ref-info` writes, for every name and attribute expression, the
fully qualified target it resolves to; a candidate's references are the
entries that target it (a module function `a._h`, a method `a.C._h`, or
the method reached through a subclass). The AST is still read for what
mypy does not report: the candidates, decorators, overrides (test
classes included), and whether a reference sits at module or class level.

- **No fallback.** An attribute mypy cannot resolve (a receiver typed
  `Any`, or untyped) is not counted as a reference to anything; it is
  listed as unresolved, and a test refuses any. Once the type gate is green
  (ADR 0068) every receiver is typed, so the list is empty and the guard
  is exact.
- **One mypy run per test session**, on a copy of the sources in a
  temporary directory with its own cache, shared by every test that needs
  references.
- **A differential.** A second checker, written independently and
  matching by name and receiver, is kept beside it: once every helper is
  folded, no collision hides one, and the two must agree exactly on the
  package.

Options were keeping name matching with receiver rules (cheap, and still
a guess wherever two classes share a private name) or another resolver
(pyright exports no resolved references in a stable form; a hand-written
resolver would be a type checker of its own). The cost: the fast gate runs
mypy once more, and the guard depends on the gate being green.

## Amended 2026-12-19: one class for the one kind of check, and the inner types it left

`SeriesCheck`, the abstract base of `Check`, was a seam for kinds of check
whose reason ended with ADR 0043 and this ADR: one subclass in
`gregoreo/`, a generic parameter no second kind bound, and contract
docstrings split between the two classes. Decided:

- **`SeriesCheck` is folded into `Check`.** Every use names `Check`
  (`isinstance(c, Check)` where the store tells a check from another
  deciding projection); its contract docs moved to `Check` and
  `gregoreo/facts/docs/checks.md`. A drop's edge is decided in
  `Check.apply`, beside the sample's, from the same transition table.
- **The series state is its own module**, `facts/domain/checks/series_state.py`:
  `SeriesState`'s variants, `SeriesState.Variant`, the window, and its
  23-byte codec as `SeriesState.encode` and `SeriesState.decode`, so the
  type owns its bytes. Options were keeping the abstract base to hold
  `check.py` under the new-module bound (a one-implementation abstraction
  kept for line count) or splitting along this seam (chosen): the state
  and its codec change together and apart from the check's decisions.
  `check.py` stays near 690 lines; moving the per-series automaton out of
  `Check` is a redesign of its own.
- **The writer's store is `Writer.Store`**, a Protocol nested in `Writer`
  (the four members it calls: `append_batch`, `close`, `on_durable`,
  `status_view`), which `TimeSeriesStore` satisfies structurally: the
  writer's view of its store, no one else's, so nested as this ADR's
  inner-types rule asks. A test's double needs those four, not a store.

## Amended 2026-12-20: overrides follow inheritance, each class named in full

The override exemption first read "a name defined as a method in more than
one class of `gregoreo/`". Matched by name, an unrelated class's method
hid a helper: `DecisionLedger._opened` had one caller and escaped because
`TenantLog` also has an `_opened`. Then matched along inheritance but by
the classes' simple names, two unrelated classes of one simple name still
exempted each other: two inner `State`s, which this ADR's inner-types rule
makes the likeliest pair, or two modules' `State`.

Decided: a method is exempt as an override only when another class of its
own inheritance tree defines it too, a base or a subclass at any depth,
each class named in full (`a.A.State`, not `State`). The guard takes the
classes' bases as mypy resolved them; the second checker resolves them
from the source alone (the module's own classes and its imports, through
re-exports), so neither trusts a simple name. Options were:

- **by name** (the first rule): any same-named method anywhere exempts; an
  unrelated class's method hides a helper, and each fold exposed helpers a
  collision had hidden;
- **by inheritance, simple names**: closer, but a class's simple name is
  not its identity, and the inner types this ADR asks for share names by
  design;
- **by inheritance, full names** (chosen): exact for the classes of
  `gregoreo/`. Its cost: the second checker carries a small resolver of
  its own for bases and imports.

What it found: twelve single-use helpers in `gregoreo/` that a same-named
method elsewhere had exempted, each folded into its one caller.

The second checker is independent in shape, not in every answer: it
resolves `self._x` and `cls._x` to the class holding the method and its
bases, and matches any other receiver by name, so where two unrelated
classes share a private name reached through another receiver it answers
"two callers" or "another module" where the guard, by mypy's targets,
answers "one caller". The package's answer is the same from both (a test
holds them equal), and the scenario tests pin each checker's answer to
the same-named-classes shapes separately.

A class's full name is its whole scope. A class anywhere under a function
is named by the guard as mypy names it, `m.Handler@26` (its line kept: the
line is what tells it from another `Handler`), and so is an inner class of
such a class, `m.S@27`, not through its owner; the second checker names it
by the functions and classes it is defined in, `m.f.Handler`. Named by
module and simple name alone, two `Handler`s of two functions of one
module (an HTTP adapter's per-factory handler is the shape) exempted each
other's helpers in both checkers. Two classes of one name in one function
cannot occur: the type gate refuses them (mypy: name already defined).

Where mypy exports no reference for a base, a bare name of a class of an
enclosing function, the guard reads it from the source: the class of that
name in the nearest enclosing function, in its body or under an `if`, a
`try`, a `with` or a loop of it (never inside a function or class nested
in it), outward. So a true override between two local classes is one tree
in both checkers. A base named before its function's own class is defined
is refused (`m.py:6 class B: its base A is the function's class of line
10, named before it is defined (an UnboundLocalError at run time)`): it
fails at run time, and mypy does not report it. A class of an enclosing
function defined after the inner function is followed: it is bound by the
time the inner function runs. The second checker
follows a dotted base of any length (`a.A.State`, `A.B.State`, and
`x.A.State` through `import a as x`): its first name is looked up in the
class's own body, then each enclosing body outward, then the imports, then
the module. It also takes an import under another name as a use of the
imported name (`from a import _h as h` is a use of `_h`). A base held in a
variable (`Base = C`, `class D(Base)`) or made by a call is followed by
neither: both flag the true override as a helper, a loud failure rather
than a silent exemption. Not followed either, each loud or held by the
type gate, none in `gregoreo/`: a parameter or local variable shadowing an
enclosing function's class used as a base (exempt silently in both
checkers; mypy refuses the base); a bare base naming both a module class
and a class the enclosing function defines after the inner function (the
guard follows mypy's module class, the second checker the function's); in
the second checker, a relative import (`from .a import _h as h`, reaches
nothing) and an aliased import never used (a use there, none for the
guard).

## Amended 2026-12-20: no table of check types

`ingest`'s config loader read a check through a table of check types, per
type a constructor typed to take any arguments and its keys' tests; one
row, `threshold`, was left (renamed `_parse_check` above). The table's
reason, several kinds of check, ended with ADR 0043 and this ADR, and its
untyped constructor hid the parameters' types from the type gate
(ADR 0068). Decided: the loader reads the one type's keys one by one, each
typed exactly, and builds `Check` itself; `_parse_check` and the table are
gone. Every refusal and its message is as before, in the same key order.
The two parsers the table named, `parse_duration` and `parse_debounce`,
are public: the marble diagrams of `gregoreo/facts/docs/checks.md` are
written in the check files' grammar and read through them, a second user
outside the package (as private names, the closure rule would fold the
debounce parser into its one caller in `gregoreo/`).

## Amended 2026-12-21: the scratchpads

Three types decided on the side for the record about to be written, and
dropped after it, were each called a batch: `CheckBatch` (a check's phase
and alert decisions), `RecordBatch` (the registry's definitions and
duplicates) and `HABatch` (the scraping leaders' elections). "Batch" is
already the word for the samples one request carries (ADR 0013's group
commit, the writer's batches, remote write's batch), so one word named
two things: the samples, and what is decided about them on the side.

Decided: the three are scratchpads, `CheckScratchpad`, `RecordScratchpad`
and `ScrapingScratchpad`, one glossary entry "Scratchpad" for all three.
The factory methods that make them follow the type: `Check.scratchpad()`,
`SeriesRegistry.scratchpad()`, `HALeaders.scratchpad()` and
`DecidingProjection.scratchpad`; the module `checks/batch.py` is
`checks/scratchpad.py`. A method named `batch()` returning a scratchpad
would be two words for one thing. "Batch" stays wherever it means the
samples.

So `HABatch` leaves the acronym rule's list above, and the closure costs'
list reads `RecordScratchpad.record` and `ScrapingScratchpad.decide` where
it says `RecordBatch.record` and `HABatch.decide`. The HA family
(`HALeaders`, `HALeaderChanged`, `HAConfig` and the rest) is not renamed
here. A rename only: no stored or wire string carries any of the three
names, so no byte changes.

## Amended 2026-12-21: the series phase machine is its own type

The third amendment above left open "moving the per-series automaton out
of `Check`": `Check` was two things in one class of 689 lines. It was the
aggregate over many series (their states, groups, each group's count of
firing series, two outboxes, a snapshot), and it was the machine one
series runs (`edge`, `evaluate`, `_step`, `_continued`, `_wait`, and the
window a phase change records). The glossary, the event-storming map and
ADR 0044 already called the second the "series phase machine", with no
code name; the code and the docs also called it the debounce machine,
the threshold automaton, and said "the check is the eFSM".

Options were:

1. **Leave it in `Check`**, and do only the smaller changes around it.
   `Check` keeps saying it is the eFSM while it holds N series, and the
   glossary's term keeps no code name.
2. **Nest it, `Check.Machine`**, as this ADR's inner-types rule reads at
   first sight. Nested, it says it is the check's alone. It is not: it
   holds no state of the check's (four guards fixed when built, and a pure
   step over a `SeriesState` it is handed), ADR 0044 ends every check's
   pipeline of operators in this one machine, and a test steps it with no
   aggregate around it.
3. **Its own module and type (chosen):** `SeriesPhaseMachine` in
   `facts/domain/checks/series_phase_machine.py`, a frozen value of its
   four guards, beside `series_state.py`.
4. **Nest `SeriesState` in the machine**, its state for one series. Not
   done: one machine serves every series of a check, so the state is the
   series', not the machine object's; and `SeriesState` is a term with its
   own codec, read by `query` and by many tests.

Decided:

- **The series phase machine is the eFSM; a check runs one over each of
  its series.** The bullet above that says "the check is the extended
  finite state machine" now reads so: the finite state, the extended
  variables, the guards and the table are the machine's. One name for it,
  `SeriesPhaseMachine`, in the glossary; the synonyms are swept from the
  code and the living docs.
- **The move is verbatim.** `edge`, `evaluate`, `_step`, `_continued` and
  `_wait` keep their names and bodies; the closure that gave a phase
  change its window becomes the method `window(edge, before, after, now)`.
  `Check` keeps `evaluate(current, sample)` and `phase_change(...)` as
  thin methods over the machine: they are the seams test doubles override.
  `Check.edge` moves with no delegator, which would be a second name.
- **The guards are stored once.** `Check.threshold`, `debounce`,
  `resolve_debounce` and `max_gap` are read-only properties over the
  machine. Two copies could disagree; assigning one now raises
  `AttributeError`. That closes a hole rather than losing a feature:
  before, `check.threshold = 0.9` changed what the check decided and what
  `definition()` said, while the version, cached at the first read, kept
  naming the old definition, so two definitions ran under one identity
  (ADR 0026).
- **The guards are validated by `Check`, as before**, in the same order
  and with the same messages (`max_gap`, then `independent_by`, then the
  threshold). The machine takes its guards as given; moving the checks
  into it would change which message a doubly wrong definition gets.
- **`phases.SampleEdge`**, the seven edges a sample takes, and `edge_of`
  overloaded so that the default cause returns it. `window` then matches
  every sample edge with no `DROPPED` arm that no input reaches; the last
  arm of the match keeps a `no branch` pragma, reworded, as the last arm
  of any exhaustive match without a wildcard does (ADR 0068). A test holds
  that `SampleEdge` is exactly the edges of the table's sample rows.

Not done, and why: renaming `evaluate` to `step` (the domain verb is
"evaluate", and unchanged names keep the change a move); one pass that
returns the state, the edge and the window together (it would save calls a
sample, but `evaluate` returning a state and `phase_change` deriving the
fact from the pair are the seams of about 20 test doubles); making
`DROPPED` reach `window` (the drop would have to invent an `after` and a
`now` the arm does not read).

Consequences: one more Python call per evaluation (the delegation to
`SeriesPhaseMachine.evaluate`). Live, a sample is evaluated twice per check
that observes it (the scratchpad's `decide`, then `apply`), so 2K more calls
a sample for K checks; on replay once, K more (measured: 2, 4, 6 and 1, 2,
3 for K = 1, 2, 3). No new allocation; an evaluation that takes an edge
builds one closure and one tuple fewer, since the window's closure is gone
(live, two of each per sample and check). With the decision ledger's change
of the same day (ADR 0068), which takes one `holds` call off every sample,
the two together cost 2K − 1 and K − 1. No
behaviour, byte or check identity changes; `EVALUATION_SEMANTICS` stays 1.
`check.py` falls to about 550 lines. What would change this: a second
builder of machines (the check language's operators), which would then
decide its own refusal order.

## Amended 2026-12-23: the HA family is renamed

The amendment on the scratchpads says that the HA family is not renamed
there. ADR [0073](0073-scraping-clusters-not-ha-pairs.md) renames it, so the
acronym rule's list above loses these names; the rule itself stands.

| Was | Is |
|---|---|
| `HALeaders` | `ScrapingLeaders` |
| `HALeaderChanged`, `HALeaderEntry` | `ScrapingLeaderChanged`, `ScrapingLeaderEntry` |
| `HAConfig` | `ScrapersConfig` |
| `HAConfigApplied`, `HAConfigEntry` | `ScrapersConfigApplied`, `ScrapersConfigEntry` |
