# 8. Delivery position in a cursor file next to the log

- Status: Superseded by 0009
- Date: 2026-12-09
- Commits: 7e874e3

## Context

ADR 0006 needs the delivery position to survive restarts.

## Decision (at the time)

`<wal>.cursor`: write a temp file, sync it, rename it over the old one, sync
the directory. A missing cursor meant "first start": set it to the last LSN
so history isn't sent.

## Why it was replaced

It was the only state not derived from the log: a second durability
mechanism with its own failure modes, two extra syncs and a rename per round,
and a file to back up and keep in step with the log. See ADR 0009.
