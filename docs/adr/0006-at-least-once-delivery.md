# 6. Check decisions are delivered at least once

- Status: Accepted; refined by [0038](0038-problems-are-facts.md);
  amended 2026-12-25 by [0082](0082-delivered-names-its-notifications.md): no position;
  amended 2026-12-25 by [0032](0032-serve-and-query-are-separate-processes.md): no round in `ingest`;
  amended 2026-12-25 by [0083](0083-deliver-goes-on-from-what-is-owed.md): `deliver` reports, a portion at a time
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

## Amended 2026-12-25: no position

A `Delivered` names each notification that went out, by check, version, group and LSN, so
there is no position and no prefix to describe (ADR
[0082](0082-delivered-names-its-notifications.md)). What still has to go out is
`store.owed`, once `pending`. Delivery is at least once as before. The round still stops at the
first failure, by choice: a notifier that is down fails for everything, and each try holds up a
batch. Consumers deduplicate by `(check, version, group, lsn)`.

## Amended 2026-12-25: no round in `ingest`

`ingest` sends nothing (ADR [0032](0032-serve-and-query-are-separate-processes.md)). What is owed
is reported delivered, or failed, by a client of the ingest port. At least once holds by the order
"send, then report": a sender that dies in between finds the notification still owed and sends it
again. Whether it stops at the first failure is the sender's choice.

## Amended 2026-12-25: `deliver` reports, a portion at a time

`deliver` sends at most 100 notifications, reports them in one frame, and sends nothing more until
`ingest` has acknowledged it (ADR [0083](0083-deliver-goes-on-from-what-is-owed.md)). So a crash
repeats at most the last portion. It stops at the first failure: a report of what went out, then
one of the failure, then it ends. The next start goes on from the oldest owed.
