# 24. Tested like SQLite: full branch coverage, a failure at every write, fuzzed decoders

- Status: Accepted
- Date: 2026-12-10

## Context

Retention, snapshots and segments are next (plan of 2026-12-10). They
delete data, so a bug there loses acknowledged samples or alert history
for good. Today's suite tests behaviour well, but 8% of the branches of
`gregoreo/` never ran, and nothing ran a scenario through a failure at
each of its writes.

SQLite is the reference for "storage that doesn't lose data", and
[how it is tested](https://www.sqlite.org/testing.html) is public:

- **100% branch coverage, and MC/DC** (every condition of every decision
  shown to change the outcome on its own), by the TH3 harness.
- **Anomaly loops.** A test VFS fails the 1st I/O operation, then the 2nd,
  the 3rd, ... and after each the database must be intact. The same loop
  for out-of-memory: malloc fails at call 1, 2, 3, ...
- **Crash and power-loss simulation** through the VFS: writes after a
  "power cut" are lost or partly written, in the ways real disks do it.
- **Fuzzing** of SQL and, more to the point here, of damaged database
  files: any bytes must give an error, never a crash or a wrong answer.
- **`assert()` for invariants**, compiled into test builds.

## Decision

What we take, adapted to a Python prototype:

- **100% branch coverage of `gregoreo/`, enforced.** `pytest-cov` runs
  with every `pytest` (`addopts`), `fail_under = 100`, `branch = true`, in
  CI on Linux and macOS. A line that can't run in tests carries
  `# pragma: no cover` (or `no branch`) with a comment saying why. Today:
  the other platform's sync, a `match` that is exhaustive, and an
  `AssertionError` after one (our `assert()`). Coverage is reached with
  behaviour tests (each corrupted record kind, each bad ingestion line),
  not by calling private helpers.
- **A failure at every write.** `tests/faults.for_each_failure(scenario,
  check)` runs a scenario on a fresh `MemoryMedium` (ADR 0023) that fails at
  write 1, 2, 3, ..., once cleanly (nothing stored) and once torn (a
  partial record left), and after each runs `check` on what a restart
  sees. It stops when the scenario completes without reaching the
  failure. Every scenario that writes durably goes through it. After the
  failing write the medium is dead, as the process would be: a write on
  the way out (a `finally`, a store's `__exit__`, a handler that logs and
  re-raises) raises `RuntimeError` instead of becoming durable. A scenario
  that catches `SimulatedCrash` and completes is refused too.
- **Fuzzed decoders.** Every decoder of bytes from disk gets a Hypothesis
  test: arbitrary or damaged bytes give `WalCorrupted` or exactly what
  was written (decoded events re-encode to the same bytes; a damaged WAL
  recovers a prefix of its records), never another exception. Its first
  run found two bugs: a series definition with invalid UTF-8 or unsorted
  labels raised `UnicodeDecodeError` / `ValueError` instead of
  `WalCorrupted`.
- **Dev dependencies only:** `hypothesis`, `pytest-cov`. Runtime stays
  standard library only.

## Options

- **Line coverage, or a threshold like 90%.** Cheaper, but below 100 a new
  untested branch hides among the old ones, and line coverage counts an
  `if` whose else never ran as done.
- **MC/DC.** What SQLite requires of TH3. No maintained tool measures it
  for Python. Mutation testing (`mutmut`) is the stronger check we have:
  it flips conditions and expects a test to fail. Too slow for every run,
  so it is an occasional check, not a gate.
- **Failures injected by monkeypatching `os`.** Works against the real
  WAL, but each test fakes its own failure, and a torn write has to be
  built by hand each time. The memory medium makes both one argument.
- **Out-of-memory injection.** SQLite's second loop. Python gives no
  reliable hook into allocation failure, and the prototype doesn't
  promise to survive one (ADR 0022: correctness of features first). Left
  out.
- **Example-based tests for corrupted records only.** They pin the cases
  someone thought of; the fuzz test found two nobody had.

## Consequences

- Every pytest run measures coverage: about a second more on the suite.
- New code comes with tests for its error paths, or CI fails.
- Hypothesis keeps its example database in `.hypothesis/` (ignored by
  git); a failure it found is replayed first on the next run.
- Later tasks (segments, catalog, snapshots, retention) must run their
  durable scenarios through `for_each_failure` and fuzz their decoders.
- The failure loop runs a scenario O(writes) times: scenarios stay small.
- Coverage is not correctness: 100% says every branch ran, not that every
  combination of conditions was checked. Mutation testing is the
  occasional answer to that.
