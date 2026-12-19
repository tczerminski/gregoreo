# 68. Types are checked at the strictest level, and warnings are errors

- Status: Accepted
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
configuration below: 715 errors in 58 of the 112 files under `gregoreo/`
(union-attr 173, attr-defined 103, arg-type 102, type-arg 86, index 53, …),
and 8,380 in `tests/` and `bench/`, most of them unannotated functions.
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
