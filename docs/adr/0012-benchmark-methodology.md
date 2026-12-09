# 12. Push vs poll benchmark on a virtual clock, validated in real time

- Status: Accepted; its push-vs-poll *cost* comparison is superseded by ADR 0014
- Date: 2026-12-09
- Commits: 673e7e5, 38d4b37, ecd18f7, b193d96

## Context

The thesis of ADR 0001 is a performance and latency claim; it needs a
benchmark honest enough to show on a slide.

## Decision

- Same check code in both models; poll feeds the latest sample per series,
  stamped with the tick time. Polling at the scrape interval must give exactly
  push's transitions (a test), or comparisons are void.
- Virtual clock: data time is simulated, only processing is measured; latency
  = data-time delay + processing; utilization = processing per data second.
- `bench validate` reruns a small case in real time with a fixed tolerance
  (20 ms per anomaly) and reports the real-time slowdown instead of tuning it
  away.
- Missed = never produced a FIRING, split into unseen (no tick inside) and
  merged (alert still on from an earlier anomaly).
- Scenarios: steady, spike, storm, and mixed (a selective rule set).
- Misleading results are reported in SUMMARY.md, not tuned away.

## Consequences

- A grid that fits in ~25 min and is reproducible from a seed.
- Processing in real time is 4-10x slower (cold CPU after sleeps), so
  microsecond figures are lower bounds; this is stated next to them.
