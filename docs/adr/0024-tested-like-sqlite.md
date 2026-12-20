# 24. Tested like SQLite: full branch coverage, a failure at every write, fuzzed decoders

- Status: Accepted; refined by [0039](0039-the-disk-medium.md) (a
  system-call power-cut sweep, `kill -9` of real processes, LazyFS); CI on
  Linux only, and no other platform's sync to exclude (0052); amended
  2026-12-20: mutation testing every night over the changed files, and an
  audit of the locked packages
- Date: 2026-12-10

## Context

Retention, snapshots and segments are next (ADRs 0025 to 0029). They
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
  so it is not a gate: it runs every night over the files that changed
  (amendment of 2026-12-20, below).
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
  combination of conditions was checked. Mutation testing, every night
  over the files that changed, is the answer to that.

## Real senders

Added 2026-12-11, with remote write (ADR 0033). The unit tests prove that
gregoreo agrees with the remote write spec and with reference libraries.
`tests/containers` proves that it agrees with the senders themselves, run
as they run in production: a real Prometheus and a real vmagent in
containers (testcontainers), scraping a `/metrics` server in the test
process and writing to a real gregoreo served in a thread. That is where a
spec and an implementation drift: retries, queues and resharding, vmagent's
protocol choice, Prometheus' answer to a 415.

**What every test asserts on.** What is in the log, read back as a new
process would: the server is stopped, the log's events are read straight
from it (every CRC, the hash chain and the catalog checked), and a fresh
store is opened on it with the same config and a notifier that is down, so
recovery as a whole must succeed and it writes nothing (nothing is owed,
so the start's delivery round never calls the down notifier; with something
owed, that round would write a `DeliveryFailing`, ADR 0038). Never the
running store's memory. The oracles:

- **Prometheus' own TSDB.** A range vector in an instant query
  (`{job="t"}[10m]`) returns Prometheus' raw samples with their exact
  timestamps. Prometheus wrote them and sent them, so over the steady
  window gregoreo's WAL must hold exactly them: the same series and labels
  (plus `external_labels`, minus `__replica__`), the same timestamps, the
  values bit for bit, nothing missing, extra or twice. Across a restart of
  gregoreo and across a spell of 503s too.
- **A counter that grows by 1 per scrape**, for vmagent, which has no query
  API: its values in the WAL must be consecutive integers at strictly
  increasing timestamps, so a lost sample is a gap and a duplicate a repeat.
- **The exact events.** The non-sample events are exactly those the
  scenario implies, as a multiset: one definition per series, one
  `ConfigApplied`, one `HaConfigApplied` with HA on, the elections and
  failovers, the check's deliveries.
- **The audit agrees with the WAL** (ADR 0031): every fact in the WAL is in
  the audit at its LSN and every decision audited has its sample there.
- **What gregoreo acknowledged.** Every sample answered 204 must be in the
  log read back: a 204 promises it is durable. This also covers the edges
  the windows above leave out (a sample acked just before a stop), and the
  counter must start at 1, the target's first scrape.
- **The request log.** A subclass of gregoreo's handler, set in `serve`'s
  `ready` callback, records every request's encoding and answer, the
  samples gregoreo acknowledged, and how many of them were duplicates; the
  tests wait on those, never on a fixed sleep, and read vmagent's protocol
  choice from them.

**Two logs.** *Historical, superseded by [0039](0039-the-disk-medium.md):
`open_store` is gone, and every container test now runs once, on
`open_tenant_store` over a `DiskMedium`, segments and audit included. The
rest of this paragraph describes the setup before 0039.* Prometheus and
vmagent tests ran on `open_store`, the one-file WAL on disk. HA tests run on it too, and again on the segmented
log (`TenantLog`), with segments small enough that the traffic rolls them.
The segmented log has no disk medium yet (ADR 0023), so it runs over the
memory medium, and a restart there is `MemoryMedium.crash()`. What still
runs only in memory: the audit's agreement with the WAL (the one-file log
keeps no audit, ADR 0031), and segments, snapshots and the catalog under
real traffic, including the HA leaders a restart takes from a snapshot.
Options were one log for all (disk only has no audit to check, memory only
has nothing on disk) or this.

**Rules.**

- Images pinned by version and digest (the multi-arch index, so the pin
  runs on arm64 and amd64), the newest releases on the date in the comment.
- Fast settings: a scrape a second, a batch sent within a second, a retry
  after 100 ms. Still real time: the whole set takes a few minutes.
- Outside the 100% coverage gate, like the fuzz file: deselected by default
  (`-m "not containers"` in `addopts`), run with `-m containers --no-cov`,
  skipped with the reason when no container runtime answers, and run in CI
  in a job of their own, on Linux (GitHub's macOS runners have no Docker).
- A test hook in production code only where nothing else reaches: the
  writer's `before_submit` (a 503 before the store, nothing written) and
  `serve`'s `after_write` (a 503 after the batch is durable, so the sender
  resends what gregoreo has: a real duplicate). Each is an injected
  callable that does nothing by default, with its own unit test, so the
  gate holds without the containers.
- No runtime is a skip locally and a failure in CI
  (`GREGOREO_IT_REQUIRE_RUNTIME=1`), so a missing Docker can't pass the job.
- A loss seen in a real sender is kept as a non-strict `xfail`, so a fix
  shows as XPASS: while it is undecided, the reason names the open
  decision; once it is decided to stay as a known limitation, the reason
  says so and names the ADR that records it (the vmagent default queues,
  ADR 0033). Non-strict, so the suite neither fails while the loss is
  there nor hides the day it goes.
- What they found about the real senders goes into the ADR of the feature
  (ADR 0033, "What the real senders do").

## Amended 2026-12-20: mutation testing every night, and an audit of the locked packages

Mutation testing was an occasional check, run by hand, so a missing test
stayed missing until someone thought to run it. Decided: it runs every
night, and a surviving mutant fails the night.

- **What runs.** mutmut 3.10.0, the `mutmut` job of
  `.github/workflows/nightly.yml`, in the gates' image, so a survivor
  reproduces in the `dev` service on the same CPython. It mutates one
  operator, constant or condition of a function at a time and runs the
  tests that reach that function: the fast gate's tests, pytest's own
  selection, with `--no-cov` (`[tool.mutmut]` in `pyproject.toml`).
- **Over which files.** Not all of `gregoreo/`: 113 files, a test
  run per mutant, is more than a night. On the schedule (master), the
  Python files under `gregoreo/` that define a function and were changed
  by commits of the last 26 hours (a day, plus a margin for a late
  start); by `workflow_dispatch` on a branch, the files the branch
  changed against `origin/master`. No such file, no mutation step: the
  night ends green at once.
- **What fails.** Any survivor. The survivors (`mutmut results`, less the
  unselected files' "not checked") are uploaded as the artifact
  `mutmut-survivors`, also when the night fails half-way. Options were a
  green night with the list in an artifact, which nobody reads, or a red
  one (chosen): a surviving mutant is a missing test to write, and an
  equivalent mutant is a sign that the code can be simpler. Cost: a red
  night until that test or that simplification lands.
- **What it costs.** Measured 2026-12-20 in the `dev` image on a laptop
  VM (6 CPUs, 3.7 GiB, two children), for
  `gregoreo/facts/domain/checks/check.py` alone: 1 minute to generate the
  mutants of all of `gregoreo/` (mutmut generates every file's, whatever
  it runs), 17 minutes for the traced run of the fast gate's tests that
  maps tests to functions (paid once a night), then about 75 mutants a
  minute; the file has 513. The job's timeout, 180 minutes, comes from
  these numbers; they are Python timings and stay internal (ADR 0046).
- **What it leaves out.** The tests that read `gregoreo/`'s source instead
  of running it (the import, closure, style, purity, platform and module
  size rules, the type gate's census): mutmut runs the tests on a
  rewritten copy, in which every function is a trampoline to its mutated
  twins, so those tests fail before any mutant runs. They judge the form
  of the code; the behaviour tests are what a mutant must fail. The list,
  with its reasons, is in `[tool.mutmut]`.

Beside it, the locked packages are audited: pip-audit 2.10.1 over an
export of `uv.lock` (`uv export --locked`, every group and extra), against
the OSV and PyPI advisory databases, in `ci.yml` on every push and pull
request and in `nightly.yml` every night. Not a gate either: nothing in the
tree can make it green, since an advisory published today turns it red
with no change here. The pull request catches a known-vulnerable version
being locked; the night catches the advisory that arrives with no commit.

Neither tool is in `uv.lock` or in the gates' image: each is pinned where
it runs (`uvx pip-audit==2.10.1`, `uv run --with mutmut==3.10.0`), so its
own dependencies never enter what the gates test.
