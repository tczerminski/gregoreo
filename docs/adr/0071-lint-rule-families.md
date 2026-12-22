# 71. The lint rule families: what ruff holds, what it does not, and the per-line waiver

- Status: Accepted
- Date: 2026-12-22
- Builds on: [0022](0022-python-prototype-correctness-first-rust-later.md)
  (the Python reference is written for a human reader),
  [0068](0068-types-are-checked-at-the-strictest-level.md) (the type gate),
  [0069](0069-dead-code-is-a-gate.md) (the dead-code gate),
  [0070](0070-tests-use-public-api-only.md) (private names stay with their
  owner)

## Context

ruff ran with pycodestyle, pyflakes, isort, bugbear, pyupgrade,
flake8-simplify and bandit's checks (`E`, `W`, `F`, `I`, `B`, `UP`, `SIM`,
`S`). Those find slips. They do not find the habits that make the
reference harder to read or that hide a failure: an `except Exception` that
swallows whatever a part raises, an argument nothing reads, a bare boolean
at a call (`f(x, True)`), commented-out code, a loop written where a
comprehension says it, a test that expects an exception without saying
which.

ruff has more than fifty further rule families. Turned on all together,
most report thousands of lines of style that the formatter, mypy or the
project's own conventions already settle. Each family is a choice, and so
is each one left off.

## Options

1. Keep the eight families. Nothing new to fix, and the habits above stay
   unseen.
2. `select = ["ALL"]`, then ignore what does not fit. Each new release of
   ruff turns on its new rules unasked, and the ignore list becomes the
   record of the decision, read backwards.
3. Choose families one by one: each one on is fixed to zero; each one off
   has a reason. Chosen.

## Decision

On, each fixed to zero over `gregoreo/`, `tests/` and `bench/`:

| Family | What it holds |
|---|---|
| `BLE` | a blind `except` (see the waiver rule below) |
| `SLF` | a private member read or set from outside its class, in tests and benchmarks too (ADR 0070) |
| `PLC0414` | `from m import x as x`, which vulture counts as a use (ADR 0069) |
| `ARG` | an argument nothing reads |
| `PLW` | pylint's warnings: a loop variable overwritten, `subprocess.run` without `check` |
| `ERA` | commented-out code |
| `FBT` | a boolean passed by position: a flag is named at its call |
| `PT` | pytest's style: `pytest.raises` says what it expects |
| `RUF`, `PIE`, `RET`, `FURB`, `PERF` | ruff's own rules, code that does nothing, returns, an older idiom with a newer one, a loop that is a comprehension |

Off, with the reason:

| Family | Why not |
|---|---|
| `ANN` (annotations) | mypy at its strictest level (ADR 0068) already refuses a missing annotation, with the types checked, not only present |
| `D` (docstring style) | its rules conflict with the docstrings' style (`D401`, the imperative mood, against a docstring that says what a thing is); a docstring's content is a reviewer's to judge |
| `TRY`, `EM` (exception style) | style only: hundreds of lines (819 when counted) moving a message into a variable, with no error found |
| `PLR`, `C901` (size and complexity) | they fight the closure rule (ADR 0066): a function that folds its helpers as closures is long by design, and splitting it to please a count puts back the module-level helpers the rule removed |
| `N818` (an exception's name ends in `Error`) | the domain's names win: `WALCorrupted`, `Stopped` and `IllegalTransition` are glossary terms |
| `TC`, `CPY`, `COM` | imports for typing only are not a cost here, no file carries a copyright header, and the formatter places the commas |

Two rules of a chosen family are adjusted, each with its reason in
`pyproject.toml`:

- `PLW0108` (a needless lambda) is ignored: a lambda around a call reads the
  name when it is called, not when it is made
  (`compactor(lambda work: writer.post(work))` stands before the line that
  makes `writer`). The rule's fix reads the name at once and finds it
  unbound or the wrong object, and the rule cannot tell the two kinds apart.
- The confusable characters `RUF001` and `RUF002` report are allowed for the
  typography the pages, docs and comments mean: the en dash, the minus and
  multiplication signs, the breadcrumb's `›` and the apostrophe inside a
  word. Any other look-alike is written as an escape where a test needs one.

**A blind `except` is waived per line, with its outcome.** A broad handler
belongs only where code that is not the file's own may raise anything (a
check, a notifier, a projection, a compaction's child) and must not take
the process down. Each such line carries `# noqa: BLE001 (<outcome>)`, the
bracket saying what becomes of the error: `(quarantines the projection)`,
`(ends the round, tried again)`. A file or a directory is never switched
off, because the next handler there would come in unread. A handler catches
`Exception` unless it must hear what ends a thread (`SystemExit`, or any
other `BaseException`) and hand it on: the writer's start and a build's
future do that, and say why beside the handler.

## Consequences

- 14 broad handlers in `gregoreo/` carry a waiver with an outcome. Each is
  held by two tests: the guarded part raises an `Exception` and the outcome
  follows, and the part raises something that is not an `Exception`, which
  passes through unless the handler catches it on purpose
  (`tests/test_broad_handlers.py`). A cleanup that narrows or widens one
  fails a test.
- Every lint suppression in `gregoreo/` is listed with its line
  (`tests/test_type_gate.py`), so a new waiver is a visible change of that
  list.
- A new family is one more row here, fixed to zero in the change that turns
  it on. A new ruff release adds no rule unasked.
- The cost accepted: `FBT` and `ARG` reported about 320 call sites and
  signatures when counted (26 in `gregoreo/`, the rest in tests and
  benchmarks), each changed by hand. An override of a standard-library
  method keeps the base's parameter names even when one is unused, since a
  caller may pass it by keyword; ruff does not report an unused argument of
  an `@override` method, and the dead-code gate is told by a `del` with its
  reason (`send_error`'s `explain`).
