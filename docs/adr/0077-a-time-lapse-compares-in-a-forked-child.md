# 77. A time-lapse compares each hour in a forked child

- Status: Accepted
- Date: 2026-12-24
- Builds on: [0072](0072-ingest-has-one-thread.md) (`ingest` has one thread,
  so a fork loses none), [0076](0076-the-gates-run-in-parallel.md) (the tests
  run on every CPU, with pytest-xdist)

## Context

The long time-lapses (`-m timelapse`) took 2732 s, some 45 minutes, in one
process. Workers alone do not help much: two of the five tests, the simulated
weeks, took 1414 s and 1100 s. About two thirds of a time-lapse is not the
script but the compares: each simulated hour, everything the store answers is
held to a model and to a second store that never compacts.

## Options

1. **One process** (as it was). The script waits for every compare.
2. **Threads.** They share the stores, and the script changes those while a
   compare reads them.
3. **A pool of processes fed with copies.** The stores hold open files and
   live objects, and would have to be made picklable for the tests' sake.
4. **A fork for each compare** (chosen). A fork is a copy of the whole process
   as it was at the hour's end. The child compares, and the script goes on.

## Decision

The fixed time-lapses compare every hour, and every restart, in a forked child
(`Forked` in `tests/forked.py`), at most half as many at a time as there are
CPUs. The script itself judges, after the fork, the bound on memory, the
hour's window reads and the scans of the log. These must reach the live stores
anyway (below), and made in the child as well they cost the two-day run 48 s
of CPU instead of 35.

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
  failure is raised from one line.

## Consequences

- **What it bought.** The long runs take 526 s with 10 workers on 10 CPUs,
  about a fifth of the 2732 s, workers and fork together; the container peaked
  at 4.6 GB. The fast gate gained little: its two-day time-lapse takes about
  41 s, against 48 before, as every CPU there already has a worker and the
  live stores meet every call. The price is one helper with tests of its own,
  and a second list of calls to keep in step.
- **What stays weaker**, in the fixed runs only: what a store opened just for
  a compare leaves behind in the process, such as a module's cache, goes with
  the child (none was found in `gregoreo/`); a warning raised by a finaliser
  in a child is lost; the lists of segments, the second store's manifest and
  its size are not asked for again on the live stores.
- **Lines reached in a child are not counted** as covered. Today the suite
  reaches 100% without any time-lapse, so nothing rests on it.

## What would change this

- A second thread in `ingest`, which would end the fork.
- Compares cheap enough to wait for.
