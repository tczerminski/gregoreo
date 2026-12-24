# 76. The gates run in parallel, and coverage is proven once, without the fuzzer

- Status: Accepted
- Date: 2026-12-23
- Amends: [0024](0024-tested-like-sqlite.md) (the fuzzer's file runs beside
  the coverage run), [0045](0045-query-process-and-explain.md) (the fast gate
  within "The pre-PR gate"),
  [0063](0063-on-call-lines-and-their-invariants.md) (the coverage its planned
  tests hold)

## Context

The gates ran the whole suite twice, in one process each time: once with the
fuzzer's file (`tests/test_fuzz_decoders.py`) and once without it, both held
to 100% branch coverage of `gregoreo/`. The second run was there to show that
the coverage comes from behaviour tests and not from random inputs.

On 6 CPUs the run with the fuzzer took 828 s and the other about as long, some
27 minutes in all, with one CPU busy. In CI the two took 15:20 and 15:10 in
one run. A gate that long is run once at the end of a change, not after each
step, so a mistake is found late.

## Options

How to share the tests out:

1. **One process, twice** (as it was). Nothing to maintain, and tests never
   meet each other. It uses one CPU of however many there are.
2. **A shell script that shares the files out** over a few pytest processes
   and combines their coverage. No dependency. Measured: 325 s in four
   processes on 6 CPUs, without the fuzzer. The script has to balance the
   files, collect the exit codes and combine the coverage, which is
   pytest-xdist and pytest-cov written again.
3. **pytest-split.** Each process runs one group of the tests, cut by
   durations recorded in a file that is committed. It fits several CI machines
   better than one: something still has to start the processes and combine
   their coverage, and the durations go stale as tests change.
4. **pytest-xdist** (chosen). One pytest starts the workers, hands them tests
   and reports once; pytest-cov combines the workers' coverage and applies the
   bound to the sum. How it hands them out is `--dist`:
   - `load`, the default of `-n`: pending tests go to any free worker.
   - `loadfile`: all tests of a file go to one worker. It hides tests that
     depend on their file's order, and the run lasts at least as long as its
     longest file.
   - `worksteal` (chosen): the tests are divided evenly at the start, and a
     worker that runs out takes some from another. pytest-xdist's
     documentation expects it to do better than `load` where tests differ much
     in length. Here the longest takes about 41 s and most take milliseconds.
     `load` and `loadfile` were not timed on this suite.

How many times to measure coverage: twice as before, or once.

## Decision

The gates run two pytest commands, the same in `compose.yaml` and in
`AGENTS.md`:

```sh
PYTHONDONTWRITEBYTECODE=1 uv run pytest -q -n logical --dist worksteal --ignore=tests/test_fuzz_decoders.py
PYTHONDONTWRITEBYTECODE=1 uv run pytest -q -n logical --dist worksteal --no-cov tests/test_fuzz_decoders.py
```

- **One coverage run proves what two did.** A test can add covered branches
  and can take none away. If the suite reaches 100% without the fuzzer, the
  suite with the fuzzer does too, so after a green run without it the run with
  it could not be red on coverage. What it still added was the fuzzer's own
  tests. They now run by themselves, with no coverage, which says nothing about
  them.
- **`logical`, not `auto`.** With psutil installed, as it is here for the
  benchmarks, `auto` counts physical cores and `logical` counts logical CPUs.
  A CI runner has 4 virtual CPUs on 2 physical cores: `auto` would start 2
  workers there, `logical` starts 4.
- **`-n` is not in `addopts`.** There it would hold for every pytest, one file
  run by hand included, and starting the workers costs one file more than it
  saves: `tests/test_wal.py` takes 0.15 s in one process and 2.5 s with 10
  workers.
- **Between them the two commands run every test of the plain run exactly
  once.** `tests/test_gates.py` holds that, with the commands themselves, the
  coverage bound and the absence of `-n` in `addopts`.
- **A leak found at a worker's end still fails the run.** In one process
  pytest collects garbage once more at the end, and a socket found open then
  fails the run. A worker does that after its last report, and pytest-xdist
  drops the error: a leak in a worker's last test left the run green. A
  session fixture in `tests/conftest.py` now collects before that report.
- **After each test, a file it left open fails it, by name** (`_files_closed`
  in `tests/conftest.py`). A record file is the bare number `os.open`
  returned: it has no finaliser, so nothing closes it and nothing warns. The
  cases of one crash sweep left about 8,500 of them open in their worker, and
  `select`, which refuses a descriptor of 1024 or more, then failed in a later
  test of that worker, in 2 of 3 runs. Serially the order had hidden it.
  - The other option was a finaliser with a warning on the record file:
    production code for the tests' sake, and reported at whichever test runs
    when it is collected.
  - It ignores what is not a regular file (sockets, which warn by themselves,
    and directories, one of which a reader's medium holds) and the
    environment's own files (matplotlib keeps its fonts open).
  - Its limits. A file that a module's or a session's fixture leaks is blamed
    on nobody. Pipes are not looked at. A wider fixture that keeps a file open
    and is first asked for inside a test, through `getfixturevalue`, blames
    that test.
  - Cost: a few seconds of the suite's time at most, 115 to 122 s with it
    against 111 to 117 s before, on 10 CPUs. A test that seems to leave a file
    is looked at again for up to 5 s, as another thread may be reading it at
    that moment; only a failing test waits that long.
- The nightly deep run and the long time-lapses use the same options. The
  process tests stay in one process.

Measured on 10 CPUs: the suite without the fuzzer takes 84 to 99 s (ten runs,
100% branch coverage each time), the fuzzer 8 s, and all the gates 107 s,
without building the image. The suite as it was when this was decided, before
its heaviest tests were made cheaper, took 111 to 117 s with 10 workers and
145 s with 20: more workers than CPUs is slower. No parallel run on a CI runner
has been measured yet.

## A time-lapse compares each hour in a forked child

**Context.** The long time-lapses (`-m timelapse`) took 2732 s, some 45
minutes, in one process. Workers alone do not help much: two of the five
tests, the simulated weeks, took 1414 s and 1100 s. About two thirds of a
time-lapse is not the script but the compares: each simulated hour, everything
the store answers is held to a model and to a second store that never compacts.

**Options.**

1. **One process** (as it was). The script waits for every compare.
2. **Threads.** They share the stores, and the script changes those while a
   compare reads them.
3. **A pool of processes fed with copies.** The stores hold open files and
   live objects, and would have to be made picklable for the tests' sake.
4. **A fork for each compare** (chosen). A fork is a copy of the whole process
   as it was at the hour's end. The child compares, and the script goes on.

**Decision.** The fixed time-lapses compare every hour, and every restart, in a
forked child (`Forked` in `tests/forked.py`), at most half as many at a time as
there are CPUs. The script itself judges, after the fork, the bound on memory,
the hour's window reads and the scans of the log. These must reach the live
stores anyway (below), and made in the child as well they cost the two-day run
48 s of CPU instead of 35.

- **Why a fork is safe here.** A fork copies only the thread that calls it: a
  lock another thread holds would stay locked in the child for ever. `ingest`
  has one thread (ADR [0072](0072-ingest-has-one-thread.md)). `Forked` refuses
  to fork while `threading` lists any thread but the caller's. Two it does not
  list belong to the test runner, faulthandler's watchdog and pytest-xdist's
  receiver, and hold nothing a compare uses. A thread that a library starts in
  C would not be seen either: that is the rule's limit.
- **A failure keeps its hour.** A child that fails, dies, ends without having
  finished its compare or runs for more than 600 s fails the test with the hour
  and what the child said. A failure in the script has its hour in a note.
- **A failure is short.** A time-lapse, fixed or drawn, runs without `CI` in its
  environment. With it pytest writes the whole diff of two long lists: 8 minutes
  and 69 MB for one planted defect. On a slower machine the child would be
  killed at its 600 s first, with no values shown. Hypothesis has chosen its
  profile by then, so the examples stay the same.
- **The live stores still meet every call.** A read leaves something behind
  too: a segment read since the start is checked when it is deleted, one never
  read is not. In a child that goes with the copy, so the script makes the
  child's reads and writes again on the live stores. It does so after the fork,
  not before, as a write can refresh what an idle store would have answered
  wrongly. The first version did neither, and lost three comparisons: two
  defects planted on purpose passed where the old code had failed, and most
  deleted segments were no longer checked (16 of 36 had been read, against 35).
  `tests/test_compaction_store.py` now holds the two ways of running to the
  same calls.
- **The drawn time-lapses compare in the test's own process.** Hypothesis tells
  failures apart by their type and the line that raised them, and every child's
  failure is raised from one line. They also hold the coverage: lines reached
  in a child are not counted.

**What stays weaker**, in the fixed runs only: what a store opened just for a
compare leaves behind in the process, such as a module's cache, goes with the
child (none was found in `gregoreo/`); a warning raised by a finaliser in a
child is lost; the lists of segments, the second store's manifest and its size
are not asked for again on the live stores.

**What it bought.** The long runs take 526 s with 10 workers on 10 CPUs, about
a fifth of the 2732 s, workers and fork together; the container peaked at
4.6 GB. The fast gate gained little: its two-day time-lapse takes about 41 s,
against 48 before, as every CPU there already has a worker and the live stores
meet every call. The price is one helper with tests of its own, and a second
list of calls to keep in step.

**What would change it:** a second thread in `ingest`, which would end the
fork; or compares cheap enough to wait for.

## Consequences

- The gates take minutes where they took almost half an hour, so they can run
  after each step.
- **A test may not depend on its neighbours or on an idle machine.** Which
  tests share a worker, and in what order they run, changes from run to run. A
  guard against a hang has to be generous, and what a test opens it closes
  even when it fails (`docs/gotchas.md`, "Testing gregoreo").
- **A hidden dependence on order may show later**, as a test that fails once in
  many runs. Ten runs with the files in shuffled orders were all green: evidence
  for the orders tried, not a proof. Such a failure is a defect of the test, and
  is mended there, not by running again. `-n 0` runs the same command in one
  process.
- **Output is not in order.** Tests of different files interleave, and under
  `-s` what a worker prints to stdout is lost, because pytest-xdist talks to
  its workers over it. Captured output still appears in failure reports.
- **Memory grows with the workers:** each is a process with the whole suite
  imported. The gates' container peaked at 4.0 GB with 10 workers, page cache
  included. A container with many CPUs and little memory can have a worker
  killed. pytest-xdist reports the test it was running as failed and starts
  another worker, so the run is red, not short of tests. `-n 4`, say, asks for
  fewer.
- Every worker must collect the same tests in the same order, or pytest-xdist
  refuses the run: a test's parameters may not come from a set.
- Two more development packages, pytest-xdist and execnet, which it needs.
  Neither is a dependency of gregoreo.

## What would change this

- Coverage lost between workers: a run below 100% that is green in one process.
- The longest test becoming the length of the run: then that test is split, as
  no number of workers shortens it.
- A suite too long for one machine: then the tests are cut over several, which
  is what pytest-split is for.
