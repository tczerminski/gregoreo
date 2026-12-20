# 47. Tests by a separate author: the tests come first, and the implementer may not touch them

- Status: Accepted; amended 2026-12-20 (the test author mutates the
  implementer's diff before review; bench code is an implementer's)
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

## Amended 2026-12-20: a mutation pass in each round, and bench code by an implementer

The split above leaves two gaps. Tests written first and green after can
still let a changed condition through, and the decision finds that only
at review ("Reviewers ... run mutation probes"), a round after the
implementation, by someone other than the tests' author. And it does not
say who writes the benchmark's code (`bench/`), which is outside the
coverage gate: its tests' author had written it too, so one author wrote
both sides, which is what this ADR exists to prevent.

Measured on the branch that added this amendment, with hand-written
mutants of bench code. In three review rounds where one author wrote both
the code and its tests, 8 of 28, 14 of 35 and 24 of 53 mutants survived
(29%, 40%, 45%). With a separate implementer, the test author's pass over
the next diff left 4 of 23 surviving, each pinned or simplified away
before review, and the review after it found 2 survivors of 31.

Decided:

- **The test author mutates the implementer's diff.** After the
  implementer's commits, and before review, the test author mutates the
  lines that diff changed and pins every survivor with a test that fails
  on the mutant. An equivalent mutant is not ruled away: it is a sign that
  the code can be simpler, and goes back to the implementer, unless the
  mutant is no simpler than the code, so that the code is already the
  simpler one: it adds to the code, or spells the same decision no
  shorter (`== "remote_write"` for `!= "text"`, where only those two
  values can reach the line). Review then starts from a diff no known
  mutant survives.
- **Bench code is written by an implementer.** The test author writes only
  the tests of `bench/`; the code they test is an implementer's, under the
  same rules as `gregoreo/`.

Cost: one more step between the implementation and its review, and a
second author for a change to `bench/`. The other option was the review
finding the survivors, a whole round trip later. The mutants are written
by hand: a mutation tool was tried and dropped (ADR 0024, amendment of
2026-12-20).
