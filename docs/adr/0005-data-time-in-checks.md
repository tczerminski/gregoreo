# 5. Checks measure time from sample timestamps; NaN is no data

- Status: Accepted; amended 2026-12-13 by [0043](0043-one-check-type.md)
  (debounce is a count of samples or a duration) and
  [0044](0044-the-check-language-and-the-config-compiler.md) (absence
  decidable in data time through a watermark, planned)
- Date: 2026-12-09
- Commits: 9feade6, 2cd6d63, 2d868bf, f338646

## Context

Checks debounce ("above for 30 s", "fine for 30 s before resolving"). A check
must make the same decision on replay, possibly days later, as it did live.

## Decision

- Time in a check is data time: durations are measured between sample
  timestamps, never the wall clock. Debounce is `for_duration` and
  `resolve_for`.
  - 2026-12-13: replaced by `debounce` and `resolve_debounce`, each a
    count of samples or a duration in data time; ADR
    [0043](0043-one-check-type.md).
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

## Amendment (2026-12-13): a count or a duration, and absence later

- **Debounce** is now `debounce` and `resolve_debounce`, each either a
  count of samples of the series (`Samples(n)`, the first sample counted
  as 1) or a duration in data time (`Duration(ms)`). `for_duration` and
  `resolve_for` are refused by name. Time is still data time only: a
  count needs no clock at all. ADR [0043](0043-one-check-type.md).
- **NaN** is still no sample: it neither counts in a count window nor
  breaks one.
- **"A series stopped reporting is not a check"** holds today. The planned
  watermark (a fact in the log saying how far the tenant's data time has
  reached) would make absence decidable in data time, deterministic on
  replay, as the `absent` operator. ADR
  [0044](0044-the-check-language-and-the-config-compiler.md).
- **"Never the wall clock"** still holds for every check over samples.
  Escalation is planned as a check over delivery facts whose time comes
  from wall-clock ticks: facts in the log that `deliver` reports, never a
  clock a check reads. ADR
  [0044](0044-the-check-language-and-the-config-compiler.md), "Decision
  5: wall-clock ticks".
