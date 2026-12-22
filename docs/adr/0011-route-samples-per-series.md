# 11. Route samples only to the projections that select their series

- Status: Accepted; measurements superseded by
  [0014](0014-alerting-cost-against-a-real-stack.md) and
  [0046](0046-measure-what-transfers.md) (the in-process poll is no cost
  baseline, Python timings stay internal); the decision stands on the
  operation count: a sample costs the checks that observe its series (13
  of 1,000 in `mixed`), not every check
- Date: 2026-12-09
- Commits: f58c08e, 6f73c14
- Renamed 2026-12-10: `selects` is now `observes`, `Selective` is now
  `Observer`. Routes are the observers of a series, declared by the
  projection, not registered from `apply`.

## Context

The store handed every sample to every projection and each check discarded
samples of series it doesn't track: ~0.16 µs per check per sample. With
selective rule sets (benchmark `mixed`: 1,000 checks, 13 matching a series),
push paid for all 1,000: 209 µs per sample, 103x a 15 s poll and 8x a 1 s poll.

## Options

1. Keep dispatching to all; make the discard cheaper. Still O(K) per sample.
2. Match each sample against an index of check matchers. Per-sample work and
   a second index to maintain.
3. Decide once per series, when it is defined, and keep a route per series.
   Labels never change; a series has one definition and many samples.

## Decision

Option 3. A projection may be `Selective` (`selects(labels)`); for
`SeriesCheck` it is the matcher, the same method `apply` uses to start
tracking a series, so routing cannot change a decision. Definitions reach
every projection; a projection without `selects` gets every sample. Routes are
built live, on replay and during a late subscriber's warm-up; a `selects` that
raises quarantines at that definition.

A follow-up in the same spirit: after each append the store drains only the
checks that got an event (draining all 1,000 was 72% of push's cost after
routing). Rejected alternative: a "has transitions" flag on the Check
protocol, which every check type would have to keep right. Replay still
drains every check, in check order, so delivery order is identical live and
after a restart.

## Consequences

- Push pays per matching check. Mixed, memory, N=10,000, K=1,000 (a series
  matches 13.3 checks), evaluation cost per sample: 209 µs before, 70.9 µs
  with routing, 23.6 µs with the drain fix too; polling every second costs
  26.3 µs. Utilization 2.12 -> 0.74 -> 0.27 (above 1.0 push could not keep
  up in real time). Runs 20261209T105058Z, 112135Z, 114746Z.
- Steady (every check matches every series) is unchanged, as expected.
- What remains is definitions: a new series still meets every projection
  (apply + selects), O(K) per new series. Cheap for long-lived series,
  dominant in short benchmark runs and in bursts of new series. Next
  candidate: an index from label pairs to checks.
- A new series costs O(projections) to route; memory is a tuple per series.
- A live projection's selection can't change; a new matcher is a new check.
