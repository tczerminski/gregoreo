# 68. Types are checked at the strictest level, and warnings are errors

- Status: Accepted;
  amended 2026-12-25 by [0038](0038-problems-are-facts.md):
  `DeliveryFailing` is now `DeliveryFailed`
- Date: 2026-12-19
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md) (the Python reference
  is written for a human reader), [0024](0024-tested-like-sqlite.md)
  (the gates), [0036](0036-target-language-rust.md),
  [0066](0066-names-in-the-code-are-the-glossarys-terms.md) (the closure
  guard reads the references the checker resolves)

## Context

The Python reference had type annotations, but nothing checked them. A
wrong annotation read as documentation, and nothing caught a bytes value
formatted into a host name, a `dict[str, Any]` answer whose keys nobody
checked, or a lifecycle whose stages were `x | None` fields that each
reader rechecked with an `assert`. The closure guard (ADR 0066) needed
something more: to tell `self._run` in one class from another module's
`_run`, it needs each expression's resolved target, which only a type
checker computes.

Measured on the branch that set this up, with mypy 2.5.0 at the
configuration below: 715 errors (counted on macOS; 712 in the gates'
Linux container: amended 2026-12-20, below) in 58 of the 112 files under
`gregoreo/` (union-attr 173, attr-defined 103, arg-type 102, type-arg 86,
index 53, …), and 8,380 in `tests/` and `bench/`, most of them unannotated
functions.
`gregoreo/` held 77 `assert`s, 22 `# type: ignore`s or `cast`s, and pytest
let warnings (an unclosed file, an unraisable exception in a finalizer)
pass.

## Options

1. **No type checker** (as before): annotations stay unchecked prose.
2. **mypy at its defaults**: untyped functions are not checked at all, so
   most of a codebase without annotations passes, and `Any` flows freely.
3. **mypy strict, plus the error codes strict leaves off** (chosen).
4. **pyright, strict**: as thorough, and faster; but it is a Node program
   beside a standard-library-only Python core, and it exports no resolved
   references in a stable form the guard could read.

## Decision

- **mypy, at the strictest level**, over `gregoreo/`, `tests/` and `bench/`
  with one configuration (`pyproject.toml`, `[tool.mypy]`): `strict`,
  `warn_unreachable`, and the codes `ignore-without-code`,
  `redundant-expr`, `truthy-bool`, `possibly-undefined`,
  `redundant-self`, `unused-awaitable`, `explicit-override`,
  `mutable-override`, `deprecated` and `exhaustive-match`. Tests and
  benchmarks get no relaxation: an untyped test function is annotated
  (`-> None`, its fixtures' types) like any other.
- **Warnings are errors.** No mypy option is left as a warning, and pytest
  runs with `filterwarnings = ["error"]`: a `ResourceWarning` or an
  unraisable exception fails the test that caused it.
- **mypy is pinned** (`mypy==2.5.0` in the dev dependencies, `uv.lock`): a
  new version finds new errors, so it moves only on purpose. The gates run
  `uv run mypy` in the Linux container (AGENTS.md, "Gates") and in CI.
- **No escape hatch without a pin.** A `# type: ignore[code]` or a
  `typing.cast` needs a why-comment and a line in `tests/test_type_gate.py`,
  which lists each one; `gregoreo/` has none. A test may keep a deliberate
  ignore only to prove a runtime refusal (assigning to a frozen field), pinned
  with the refusal it proves.
- **No `assert` in `gregoreo/`** (ruff's `S` rules, bandit's checks, are
  on): `python -O` drops an assert, and a broken one answers an
  `AssertionError` where the caller needs a refusal. Each invariant is,
  in order of preference:
  1. made unrepresentable in the types, so the checker narrows with no
     check at run time (a variant per lifecycle stage, as
     `SeriesState.Variant` and `Cold.Variant`; a value returned rather
     than read back from an `x | None` field; a field set at construction);
  2. an explicit refusal, with a refusal test, when it can be reached:
     through damage (bytes on disk, another process's log or audit), or by
     calling a public method out of order;
  3. for a match over a closed set, no `case _` at all: `exhaustive-match`
     proves every case is there;
  4. only what is unreachable by construction and cannot be typed away
     raises under `# pragma: no cover (<why>)`, and every such pragma is
     pinned in `tests/test_type_gate.py`.
- **Answers are typed.** The query process's answers are `TypedDict`s
  next to the code that builds them, `@final` in flat unions, so a reader's
  key is checked; a test holds that a real answer has exactly their keys.

## Consequences

- The type gate found defects in the code and in the tests, each fixed with
  its regression test first: a host printed as a byte string, a test whose
  server could never reach the 204 it meant to test, a test double of a
  shape no answer has, lifecycles whose stages were `x | None` fields.
- Annotations cost lines: `gregoreo/ingest/application/store.py` and
  `gregoreo/facts/infrastructure/tenant_log.py`, both due to be split, grew
  past their ceilings, which rose to their final sizes once.
- The fast gate runs mypy, and the closure guard runs it once more per
  test session; mypy's cache keeps the second run short.
- What mypy cannot narrow is worked around in the open, never with a cast:
  narrowing does not reach a closure defined before it (a parameter, with
  a comment, where the variable is rebound), and a class pattern does not
  narrow a generic `Recorded` (`holds` does, at a pinned pragma).
- Would change the decision: a checker that resolves references as
  exactly and runs faster in the same container, or Python's own
  type-checking story settling on another tool.

## Amended 2026-12-19: every escape hatch is pinned, not only ignores and casts

An ignore and a cast were pinned, and four other ways to tell the checker
instead of showing it were not: an explicit `Any`, a `TypeGuard` or
`TypeIs` whose body is no evidence of the type it claims (`id(p) in ids`),
a `getattr` of a literal name, and a `# noqa`. The audit table showed the
cost: its 14 encoders had dropped their `isinstance` checks for the types,
and the table, typed `dict[type, Callable[[Audited, Any], AuditEntry]]`,
erased those types again, so two encoders swapped still type-checked and
only a test of the bytes could tell.

Decided: `tests/test_type_gate.py` pins each of them by its line text (a
line number moves with every edit above it), and a new one is read before
it lands:

- **`Any`**, each with its reason: where no type can say more (struct's
  unpacked tuples, signal handlers' frame, keys only compared, one undo
  log over three overlays) and the audit table's one erasure. The table is
  built by a row maker, `_row(kind, encode)`, generic in the event, so
  each pair is checked where it is written and one alias, `_Encoder`,
  holds them; `tests/test_audit_table_gate.py` swaps pairs of encoders in
  copies of the module and expects mypy to refuse every copy. A row is a
  `_Row`, not a tuple, and the table takes rows only (`_from_rows`), so a row
  written as a plain `(kind, encode)` pair, past `_row`, is refused too
  (amended 2026-12-20: built with `dict([...])` of pairs, the table took
  either). The store's
  log port is generic in its encoding (`EventLog[Encoded]`); the store
  binds it once in a generic `__init__`, in one closure that admits a batch
  with the log's encoder and writes it, so the store itself is not generic.
  Options were a generic store (invariant in the encoding, as the port is:
  no default fits every log, and every annotation naming the store would
  name its log's encoding) or `Any` (a log's encoding handed to another's
  `append_encoded` type-checks).
- **Narrowings** (`TypeGuard`, `TypeIs`): only with an `isinstance` of the
  class they name in their body. Where the evidence was an id, the
  lookup itself types the answer: the store and `Deciding` keep the checks
  in a dict by id (`by_id.get(id(projection))`), which also keeps a
  runtime-checkable Protocol's `isinstance` (it inspects every member) off
  the per-sample path; `tests/test_routing.py` counts those calls over a
  batch and expects none.
- **`getattr` of a literal name**: what only some projections have (an
  Observer's `observes`, a check's `identity` or `name`), read without a
  Protocol `isinstance` for the same per-call cost.
- **`# noqa`**, each with its reason in parentheses after its codes.

The census when this was decided: 11 `Any` lines, 3 narrowings
(`holds`, `_is_int`, `is_decision`), 5 `getattr`s and 4 `noqa`s in
`gregoreo/`.

A refusal that guards a state no input can build gives way to a type that
cannot hold it (preference 1 above): an `Episode` carries its `opening`
from construction instead of finding it among its facts, and the shard
view holds the `DeliveryFailing` that opened its open delivery problem
(`ShardView.outage`) instead of a reader looking it up on the timeline.

## Amended 2026-12-20: the count is the gates' Linux count

The 715 errors in the Context were counted on macOS. mypy checks the
branches of `sys.platform` for the platform it runs on, so the same code
gives another count elsewhere: in the gates' Linux container (ADR 0052)
the same configuration gave 712. The Linux count is the one the gates
see. The per-code figures beside it are from the macOS run.

## Amended 2026-12-21: the decision ledger takes an entry's parts

The store's dispatch matched on `entry.event` and then handed the whole
entry to the decision ledger (`DecisionLedger.applied`, `recorded`,
`fact`), to `inert` and to `closings`, which took `Recorded[SampleAppended]`,
`Recorded[Decision]` and `Recorded[SeriesDropped]`. A class pattern
narrows `entry.event` but never the generic `Recorded` around it, so each
of the three call sites needed a narrowing (`holds`, or `is_decision` for
the two kinds of decision) and a `raise` no input reaches, pinned with a
`no cover` pragma: this ADR's fourth preference.

Decided, by its first (typed away, no check at run time): those functions
take the parts, the LSN and the event, with a decision's cause as a
keyword-only `cause`. `applied(lsn, sample, decided)`, `recorded(decision)`,
`fact(decision, labels, *, cause)`, `inert(decision, quarantined, *,
cause)`, `closings(lsn, drop, ...)`. The three pinned raises are gone, and
`is_decision` with them; the census of narrowings above loses it. At run
time that is one `holds` call fewer per sample, live and on replay. The
ledger builds a `Recorded` again only where it makes a `Mismatch`, which
the store's quarantine takes whole; a sample has no cause, so the entry
rebuilt equals the one dispatched.

The sentence above, "a class pattern does not narrow a generic `Recorded`
(`holds` does, at a pinned pragma)", still holds where an entry is kept
whole (`holds` stays for those), but no pragma is pinned for it any more.

The cost: a call site now holds two integers, the entry's LSN and its
cause, which the type checker cannot tell apart once the entry is
unpacked. `cause` is keyword-only so that the one passed is visible, and
`fact` refuses a cause other than the open sample's LSN. `inert` cannot
refuse one: any integer is a place against a quarantine. Its two call
sites, the store's `_dispatch` and the warm-up from the log in
`subscribe`, are held by tests instead: in
`tests/test_decision_mismatch.py`, the entry's LSN given in place of its
cause fails
`test_a_projection_subscribed_after_a_live_mismatch_gets_the_mismatchs_decisions`
at either site, and
`test_a_live_mismatch_s_recorded_decisions_survive_a_crash_before_the_audit`
at `_dispatch`.

## Amended 2026-12-22: drawn arguments are checked against their annotations at run time

mypy checks a `@given` test's body against its parameters' annotations,
and nothing checks the strategies against them: `@given(st.integers())`
feeding a parameter annotated `Labels` type-checks, runs, and every line
after it reasons about a value of the wrong type. mypy does not compare
`given`'s keywords with the decorated signature, so the strict gate above
does not reach what the strategies produce. The same holds for a
state machine's rules, which draw through `rule` and `initialize`.

Options:

1. **Leave it to review**: a lying annotation is found only by a reader.
2. **typeguard's `check_type`**: a dependency for the tests, for the few
   annotation forms the suite does not use.
3. **A mypy plugin**: a function hook on `given` sees the keywords and
   the strategies' inferred types and can type the decorator from them
   (probed: it catches `st.text()` for `n: int`). Not chosen: it must
   rebuild the wanted signature for `self`, fixtures, `parametrize`
   arguments and positional strategies; a lie inside a container reaches
   it as `SearchStrategy[list[Any]]` (`given` takes `SearchStrategy[Any]`,
   so the element type is lost) and passes, as any strategy typed `Any`
   does; a machine's rules need a second hook; and it binds the suite to
   mypy's plugin API.
4. **A run-time check in the standard library** (chosen), under a hundred
   lines, for the forms the suite's annotations use.

For state machines, Hypothesis has no public place to wrap a rule once it
is made. Leaving the rules unchecked was weighed against exporting checked
decorators; the decorators were chosen: about ten import lines.

Decided:

- `tests/drawn_types.py` compares each drawn argument with its parameter's
  annotation before the test or the rule runs, and a mismatch fails it
  with `DrawnTypeMismatch`, naming the function, the parameter, the
  annotation and the drawn value's type.
- `tests/conftest.py` hands every collected test to `check_drawn_types`,
  which wraps a `@given` test's `hypothesis.inner_test` (Hypothesis reads
  it on every run, so explicit `@example`s are checked too).
- Every `RuleBasedStateMachine` in `tests/` imports `rule` and `initialize`
  from `tests/drawn_types.py`, which wrap the function with the same check
  and hand it to Hypothesis' own. A source scan,
  `test_no_test_file_draws_through_hypothesis_own_rule_or_initialize`,
  refuses a test file that reaches Hypothesis' own through any import of
  `hypothesis`, so a new machine cannot go unchecked unseen.
- Annotations are read on every call, not at collection: an annotation
  that cannot be resolved (a type imported only under `TYPE_CHECKING`)
  fails its own test with a `NameError` instead of stopping the session.
- An annotation form the check does not know (`Never`, `LiteralString`, a
  type variable) is refused with a `TypeError` that names it, so a new form
  is added on purpose, never passed silently.

Limits, accepted: a `NewType` is checked by its supertype (at run time a
`SeriesId` is an `int`, so only a value of another class is caught); a
generic class of the suite's own, or of any module but `builtins`,
`collections.abc` and `collections`, is checked by its origin only, since
its arguments need not be its elements; a `@given` test defined inside
another test is not collected, so it is not checked; fixtures and
`parametrize` arguments are not compared, since pytest, not a strategy,
supplies them.

Measured at this amendment: the suite's 141 collected `@given` tests draw
261 parameters and the ten machine files' rules 98, all annotated (the
check's own scenarios and canaries aside), and all matched, so no strategy
and no annotation changed. A call costs 7.6 to 7.8 µs for `get_type_hints`
and under 20 µs for the whole check (dev container, Python 3.14.11, three
annotated parameters, 200,000 calls, three runs; 16.4 to 16.6 µs in one
session and 19.2 to 19.7 µs in another, so the bound is what reproduces); an
example takes milliseconds. The cost is about 1 % on the ten machine files
under `CI=1` (101.8 s against 100.8 s), and within noise on the fuzz-heavy
`tests/test_fuzz_decoders.py` (10.70 s and 10.98 s on, 10.82 s and 10.84 s
off). What would change this: a type checker that compares strategies with
annotations, which would make the run-time check redundant.
