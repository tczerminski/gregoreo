# 5. Checks measure time from sample timestamps; NaN is no data

- Status: Accepted
- Date: 2026-12-09
- Commits: 9feade6, 2cd6d63, 2d868bf, f338646

## Context

Checks debounce ("above for 30 s", "fine for 30 s before resolving"). A check
must make the same decision on replay, possibly days later, as it did live.

## Decision

- Time in a check is data time: durations are measured between sample
  timestamps, never the wall clock. Debounce is `for_duration` and
  `resolve_for`.
- The threshold check is an explicit automaton (OK, PENDING, FIRING,
  RESOLVING; RESOLVING is FIRING to the outside), one test row per edge.
- `max_gap`: a sample after a longer silence restarts a running clock; a gap
  never changes the state on its own.
- A NaN sample is treated as no sample (Prometheus uses NaN as a staleness
  marker).
- "A series stopped reporting" is not a check: it can't be decided from data
  time, and belongs to a wall-clock system alert.

## Consequences

Replay reproduces every decision exactly. Absence of data is not detected by
checks at all, by design.
