# 57. The check language has a normative standard, and the standard is the test input

- Status: Accepted; the standard itself is a draft; amended 2026-12-16:
  five of the standard's open issues decided; two conformance targets;
  `all_firing` and `any_firing`
- Date: 2026-12-16
- Builds on: [0044](0044-the-check-language-and-the-config-compiler.md)
  (the check language and the config compiler, as direction),
  [0043](0043-one-check-type.md) (one check type),
  [0036](0036-target-language-rust.md) (two implementations, the Python
  one as oracle), [0026](0026-config-from-the-repo-identity-and-config-applied.md)
  (identity is a hash of the definition)

## Context

ADR 0044 decided the direction of the check language: gregoreo's own
language, a tree of operators ending in the threshold phase machine, WAL
events as inputs, continuous aggregation, time only from facts. It named
three starting operators and left everything exact open: the canonical
form and what is hashed, what each operator does on arrival and when time
advances, how much state it may keep, what happens to a missing value,
and how two implementations are held to the same bits.

Those answers have to exist in one place before the first operator is
written, for three reasons:

- **Two implementations.** The Python reference and the Rust port must
  decide the same (ADR 0036). "Whatever Python does" is not a
  specification: it makes every accident of the reference normative, and
  gives the port nothing to be tested against but another program.
- **Identity.** A check's identity is a hash of its canonical definition
  (ADR 0026). The canonical form must be defined to the byte, or two
  implementations hash one check to two identities.
- **Replay.** A decision is compared with its recorded self on replay,
  and a difference quarantines the check. Semantics that are not written
  down cannot be versioned, and an unversioned change quarantines a
  fleet.

## Options

1. **ADRs only.** Each operator gets an ADR when it is built. Cost: the
   language is spread over a dozen records written at different times,
   none of which is the whole; rules that cut across operators (no value,
   time advance, exact sums) have no home.
2. **The Python reference is the specification.** Cost: as above; and a
   bug in the reference becomes the language.
3. **A standard document, with a separate conformance suite.** Cost: two
   things to keep in step. The suite becomes the real specification and
   the prose a comment on it.
4. **A standard document that is itself the test input.** Its diagrams,
   trees, refusals and state tables are cases with stable ids, extracted
   by a program and run by every implementation.

## Decision

Decided: option 4.

- **`docs/check-language.md` is the normative standard of the check
  language**, written in the manner of an IETF RFC: requirement words as
  in BCP 14, numbered sections, a registry of operators, security
  considerations, and appendices for open issues and rationale. Its
  normative text binds the Python reference and the Rust port alike.
- **It is a draft.** Only the phase machine it describes is implemented
  (ADR 0043). Its registry says, per operator, `planned` or
  `implemented`.
- **Proposals are marked.** Where the standard had to choose something
  not yet decided, the choice is written as normative in the body, so
  the document reads as one language, and listed in its appendix of open
  issues with the options, a recommendation and what a different answer
  would change. Confirming an issue removes it from the appendix;
  changing it changes the sections the appendix names.
- **The standard is the input to the tests of every implementation.** A
  conformance corpus is extracted from the file itself:
  - every marble diagram (the fence `marble` for what is implemented,
    `marble-planned` for what is not);
  - every canonical tree, with its expected identity;
  - every definition that must be refused, with its diagnostic code and
    JSON Pointer, and every definition that must be accepted with a
    warning;
  - every step table: an operator's state before and after each event,
    and what it emitted.

  Each case has a stable id, in a comment line directly above its block.
  The Python reference and the Rust port must both pass every case whose
  operators are implemented; a planned case becomes required when its
  operator's status in the registry becomes `implemented`, and its
  `marble-planned` fence is renamed `marble` in the same change.
- **Rules for a case.** Its expected values are derived by hand in the
  document, never taken from gregoreo's output. It states its inputs
  completely. A floating-point expectation is exact, or states its
  rounding rule.
- **The id is in a comment, not on the fence.** The existing marble
  collector (`tests/test_marble_docs.py`) recognises only the bare fence
  `marble`, and a Markdown table has no fence. A comment line works for
  every kind of case and leaves the collector as it is, so the standard's
  executable marbles run today, in the fast gate, beside those of
  `docs/checks.md`.
- **The extractor is not written here.** The standard defines the
  formats (ABNF for the case comment, the marble rows, the step tables,
  the tree and refusal blocks) precisely enough for a test author to
  write it from the document alone.
- **A change of the language is a change of the standard**, in the same
  change as its code, with an ADR when it is a decision. A new operator
  enters through the registry, specified under the standard's fixed
  headings, with its cases.

## Consequences

- There is one place that says what a check means. ADR 0044 remains the
  record of why the language exists and of its direction; the standard
  is what an implementer reads.
- The marble diagrams of the standard that describe implemented
  behaviour run on every commit. The rest are drawn now and become tests
  as each operator lands, so an operator's tests exist before its code,
  written by neither its implementer nor the program under test (ADR
  0047).
- The standard carries identities for its example trees. Any change to
  the canonical form or to a semantics number changes them, in the same
  change, where a reviewer sees it.
- A behaviour with no case is visibly untested: the standard lists what
  its cases cannot state (limits, fuzzed bytes, batch boundaries, replay)
  and requires those of an implementation separately.
- The cost: the document is long, and a change of the language is now a
  change of prose, of cases and of code together. That is the intended
  friction.
- The open issues are not decided by this ADR. Each is confirmed or
  changed on its own; those that are architectural (the watermark, the
  acknowledgement fact, the causes of decisions not made by a sample)
  get their own ADRs.

## Amendment (2026-12-16): five open issues decided

Decided, each as the standard's Appendix A recommended. The options and
their costs are below, so this record stands without the appendix.

1. **Every check is a tree.** A definition holds `input`, an expression
   tree; a plain threshold check's tree is one `select` node. Options
   were keeping the top-level `matcher` for plain checks and adding a
   tree only for checks with operators (no existing identity changes,
   but two canonical forms for one meaning, and two validators), or one
   form for every check (chosen). Cost: every existing check's identity
   changes once, as when the debounce changed form (ADR 0043). The key
   `direction` is part of the form and always written; which comparisons
   it offers stays open.
2. **Sums are exact.** The value of a sum is the sum of its terms as real
   numbers, rounded once. Options were a running float ("subtract the
   old, add the new": the value depends on history, one very large
   contribution destroys the small ones for good, and a warm-up or a
   backtest decides differently from the live run), recomputing from all
   contributions at every sample (O(n) per sample), or an exact
   accumulator (chosen). Cost: 35 cells of state per output key against
   1, and an integer wide enough for any float in the Rust port. A term
   that is not finite gives no value rather than an infinite sum.
3. **A version per operator, and references by version.** A definition
   carries one evaluation-semantics number for the model and the phase
   machine, and each node the version of its operator. A node that reads
   another check names that check's version, which is hashed. Options
   were one number for the whole language (a change to one operator
   changes every identity) and references by name only (a changed check
   leaves its readers' identities unchanged although what they decide
   changed). Cost: the compiler must write versions, and a change of a
   check changes the identity of every check that reads it.
4. **Joins are one to one, through a named aggregation.** Each side of a
   join must already be keyed by the join's `on` labels, which for
   samples only an aggregation in the definition can do. The option
   rejected was a join that aggregates each side itself with an implied
   function. Cost: a longer canonical form; a front end may insert the
   aggregation.
5. **A missing value moves nothing.** A missing side of a join gives no
   value: not zero, and not an alert; and no value never changes a
   phase. Options were letting it resolve a firing key after
   `resolve_debounce`, or a parameter per check. Cost, accepted: a
   firing key whose data stops stays firing until its series is dropped,
   unless the author writes that with `absent`.

Decided with them, while tightening the text so that two implementations
cannot differ:

- **Steps.** A check processes an event as ordered steps: time advance
  first, then one arrival step per fact it reads at that event. A node
  emits at most one update per key per step, and nothing is merged
  across steps, so no transition is lost. Cost: a key can receive two
  updates at one event.
- **A decision never carries wall time on the data clock.** A decision
  caused by a wall-clock fact (a series dropped, a config applied) takes
  its time from its check's own clock: the wall clock decides only which
  facts are written.
- **Diagnostics are deterministic.** Each code has one rule for its JSON
  Pointer, and validation runs in stages in which a failure hides what
  lies beneath it, so the set of diagnostics for an input is exact.
- **Number tokens are typed by spelling.** A count written `4.0` is
  refused; a float written `13` is refused by its bytes, which are not
  canonical.

## Amendment (2026-12-16): two conformance targets, and what a wall-clock fact may touch

Decided: definitions have **two conformance targets**, because two
programs read them and they are not given the same thing.

- **The canonical validator**, in `ingest`: its input is bytes that
  claim to be canonical. It accepts or refuses, and changes nothing. Its
  cases are trees, refusals and warnings.
- **The compiler**: its input is a source, and its output is canonical
  bytes or diagnostics. Its cases are a kind of their own (`compile`): a
  source with the tree whose bytes it must become, or with the one
  diagnostic that must refuse it.
- **Their agreement.** Every output of the compiler is accepted by the
  validator. A source the compiler accepts never becomes a refusal of
  the validator by being normalized: the compiler changes spelling only
  (whitespace, member order, the token of a float, string escapes), and
  what the validator would refuse for its value (a negative zero, an
  unsorted list, a count written as a float) the compiler refuses first,
  with the same code at the same pointer. The one code they do not share
  is the one for bytes that are not canonical.

The option rejected was one rule, "both are run on every case and must
agree". It cannot be met: a source with a space after a colon, or `13`
for `13.0`, is what a compiler exists to accept and what `ingest` must
refuse. Cost: the corpus has one more kind of case, and what a source is
had to be written down. This standard takes the narrowest answer, a JSON
text with nothing left out; a config file language is still to be
designed, and its cases will be added beside these.

Decided with it:

- **A stream's time never goes back, in any operator.** Every update
  carries the greater of the key's previous time and the time of its
  cause. That now covers the operators that read another check's alert
  or its deliveries: an alert is a group of keys whose times are not
  ordered against each other, so one change of an alert can be older
  than the one before. Cost: one more cell of state per key in those two
  operators.
- **No update on the data clock carries wall time.** The rule that held
  for decisions holds for every update: a series dropped while it
  contributes to an aggregate leaves at once, the aggregate is emitted,
  and its time is the tenant's data time, never the drop's wall-clock
  time. The option rejected, emitting nothing until the contribution
  goes stale, leaves a deleted series in a sum for one staleness period.
- **What an object is, is checked before its members.** An unknown check
  type, operator or version is the only diagnostic of its object, since
  until it is known nobody can say which members are unknown.
- **Negative zero is a spelling.** `-0`, `-0.0` and `-0e5` are refused
  with one code wherever a number may stand, whatever a parser makes of
  the token (one reads `-0` as the integer 0, another as a float). To
  keep that complete, a token with a digit other than zero whose value
  is zero (`1e-999`) is refused as not finite ones are.
- **The nesting of the bytes has its own limit, 32 levels,** counted on
  the bytes before any parser runs, with its own code. Without it the
  limit is the JSON library's (128 in a common Rust parser, about 1000
  in Python's), and the two implementations refuse the same input with
  different codes. A valid definition nests at most 12 levels.
- **Warnings have closed lists of triggers,** since the set of
  diagnostics for an input must be exact, and "a condition that can
  never hold" is not a rule two programs apply alike. A definition that
  is as wrong but not on a list carries no warning; every canonical tree
  of the standard is also a case that must carry none.
- **The stages of validation are global.** Each stage runs over the
  whole input, a config with all its definitions included, and only when
  no earlier stage reported an error. The option rejected, stages per
  definition, makes a config's answer depend on a part that could not be
  read: a reference to a check whose bytes were refused would be
  reported as a reference to nothing. Cost: an author sees the errors of
  one stage at a time.
- **Bytes and sources are UTF-8 with no byte order mark.** A JSON
  library that guesses the encoding (Python's reads UTF-16) would accept
  what another refuses.
- **No stage reads what a later stage establishes.** The graph of checks
  (a name defined twice, a reference to nothing, a cycle, a stale
  version) is validated before key schemas and clocks, because a node
  that reads another check takes both from it. Within the stage of key
  schemas and clocks, a node above one that failed, or reading a check
  that failed, is not checked: it would need a schema or a clock that
  does not exist, and each implementation would invent its own.

## Amendment (2026-12-16): checks are combined by two operators over check references

- Decided: `all_firing` and `any_firing` join the operator registry, as
  planned. Each names two or more checks by name and version, in order
  and with no two equal, and gives 1 or 0 per key; a named check that
  has never evaluated the key gives no value. A check over one of them
  still has one condition (`above 0.5`). The options rejected were a
  second condition inside a definition (`and`, `or` between thresholds),
  which ends "one check, one condition, one phase machine", and
  operators over streams, which need a boolean kind of stream. Nesting
  goes through a named check. No exclusive or and no `not` for now.
- Decided with it: a check is OK for a key from the first sample it
  evaluated for that key, and has no state only for a key it has never
  evaluated. The options rejected were no value until the check's alert
  has changed once (then "any of a, b" says nothing while `a` fires and
  `b` has never fired) and a new fact for a check's first OK. The state
  needs no fact: it follows from the samples in the log, and a reader is
  evaluated after the check it reads. The operator that reads one check
  reads the same way. Cost: a reader has one kind of arrival that is not
  a decision. This makes `not` well defined; it still stays out.
- Decided with it: detection is separate from notification. Every check
  writes its alert changes. Every check also declares a severity, which
  is required and has no default: one of `critical`, `warning`, `info`
  and `silent`, in that order, where `silent` writes its alert changes
  and never notifies. The severity is outside the check's identity, is
  loaded from the config as a fact of the log, and is never inferred
  from another check reading it. The option it replaces was a yes-or-no
  "notifies" with a default of yes, under which a forgotten declaration
  on an intermediate check notifies twice without anyone having chosen
  that. The standard covers detection only, and reserves a warning code
  for a check that reads one which is not `silent`; the severity has its
  own decision record to come, with routing.
