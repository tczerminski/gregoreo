# 6. Check decisions are delivered at least once

- Status: Accepted; refined by [0038](0038-problems-are-facts.md)
- Date: 2026-12-09
- Commits: 6c031da, 7e874e3

## Context

A sample is durable when `append` returns; a decision made from it must not be
lost if the process dies before notifying. Replay rebuilds every decision, so
it must not notify about everything again either.

## Options

- At most once: notify live only; a crash loses decisions.
- Exactly once: needs the notifier's side effect and our record of it to
  commit together, which a webhook or pager can't do.
- At least once: remember how far delivery got; redeliver past that.

## Decision

At least once. Transitions wait in `pending`, in LSN order. A delivery
position moves only past an LSN when *every* transition at that LSN went out
(one sample can change several checks). A failing notifier is logged, never
fails `append`, and stops the round at the first failure (a position can only
describe a prefix). A check added at runtime discards decisions from warm-up.

## Consequences

Consumers deduplicate by `(check, series_id, lsn)`. Where the position is
stored: ADR 0008, superseded by ADR 0009.
