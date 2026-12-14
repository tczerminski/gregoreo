# 47. Tests by a separate author: the tests come first, and the implementer may not touch them

- Status: Accepted
- Date: 2026-12-14
- Refines: [0024](0024-tested-like-sqlite.md) (who writes the tests, and
  in what order)

## Context

ADR 0024 sets what is tested: 100% branch coverage, a failure at every
write, fuzzed decoders, refusal tests, equivalence machines. It does not
say who writes the tests.

When one author writes both the code and its tests, the tests follow the
code the author already has in mind. They pin what was built, not what was
asked. Mutation runs showed it: on a change whose code came before its
tests, 8 of 30 mutants survived, among them dropped HTML escapes. Every
line was covered, and the tests still could not tell right from wrong.

Separate authors make the tests an independent reading of the
requirements, the same reason a differential test needs an oracle that
was not derived from the code under test (ADR 0036).

## Options

1. **One author, tests first by discipline.** Cheap, but the author still
   knows the implementation it plans, and nothing checks the order.
2. **One author, a review afterwards.** A reviewer sees tests that pass
   and code they cover; a missing case is invisible.
3. **Two authors, the tests committed first, the implementer forbidden to
   change them (chosen).** The tests are written from the requirements
   alone, and a diff shows whether the implementer kept to its side.

## Decision

- **The test author** writes the tests from the requirements, the
  interfaces and the design, not from an implementation plan or from code
  that does not exist yet. The tests follow ADR 0024: real stores, hostile
  inputs, refusal, equivalence and time-lapse tests, and every regression
  its own test. They are committed on their own, before any
  implementation, and fail for the right reason: missing behaviour, not an
  import error or a typo. The commit message records the failing output.
- **The implementer** is a different author. It makes the tests pass and
  may not modify, delete, skip, `xfail` or weaken anything under `tests/`,
  nor the coverage settings. A test that looks wrong or impossible is
  reported, with evidence, and only the test author amends it. A branch the
  implementation needs and no test covers (the 100% gate fails) goes back
  to the test author too.
- **The check is mechanical.** `git diff --stat <test-commit>..HEAD --
  tests/` is empty, and so is the diff of the coverage settings in
  `pyproject.toml`. Any change there rejects the round.
- **Reviewers check the order** (the test commit comes before the
  implementation commits) and run mutation probes on the new code.
- **A person working alone** cannot be two authors. The same split holds
  across people, or across an agent and a person: whoever implements does
  not write the tests for that change.
- **Changes with no behaviour are exempt.** Docs, comments, and a rename
  with no change of logic need only the gates (the tests, coverage, the
  linter and the format check). Any change of behaviour, even one line,
  gets the full process, including a regression test.

## Consequences

- Each change of behaviour has at least two commits: the tests, RED, then
  the implementation. The RED commit is the one commit on a branch whose
  tests are allowed to fail.
- A test defect costs a round trip to the test author instead of a quick
  edit by the implementer. That is the price of the tests staying an
  independent reading.
- Coverage gaps become questions about the requirements ("what should
  happen here?") instead of tests written to cover the code that exists.
- The exemption for changes with no behaviour keeps docs and renames
  cheap; deciding whether a change has behaviour is part of the review.
